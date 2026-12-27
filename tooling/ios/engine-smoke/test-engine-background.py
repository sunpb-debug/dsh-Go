#!/usr/bin/env python3
"""Run production EngineLifecycle against a synthetic loopback HTTP peer on macOS.

Pass --simulator <booted UDID> to exercise iOS Foundation instead of macOS.
Does not start PiP, a phone task, or a real user engine.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import platform
import select
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

if sys.platform != 'darwin':
    raise SystemExit('Requires the macOS Foundation/Swift toolchain')
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--simulator', metavar='UDID', help='booted iOS Simulator')
args = parser.parse_args()
root = Path(__file__).resolve().parents[3]
source = (root / 'app/ios/Runner/EngineChannel.swift').read_text()
production = source[source.index('private final class EngineLifecycle:'):source.index('/// dsh/runtime:')]
posts = {}


class Peer(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        if self.path.startswith('/slow-auth/') and self.disconnected(10):
            return
        if self.path.startswith('/offline/'):
            self.disconnected(30)
            return
        self.send_response(303)
        self.send_header('Set-Cookie', 'dsh-auth-test=synthetic')
        self.end_headers()

    def disconnected(self, seconds):
        # No further input is expected on this HTTP/1.0 connection. Return on
        # cancellation instead of writing a late reply to a closed socket.
        return bool(select.select([self.connection], [], [], seconds)[0])

    def do_POST(self):
        value = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        assert self.headers['Cookie'] == 'dsh-auth-test=synthetic'
        endpoint = '/dsh-go/v1/lifecycle'
        assert self.path.endswith(endpoint)
        prefix = self.path[:-len(endpoint)]
        # The same delay after a background ACK must still trigger recovery.
        slow = prefix == '/slow-post' or (prefix == '/warm' and value['foreground'])
        if slow and self.disconnected(10):
            return
        if not prefix:
            posts[value['revision']] = value
        # The bridge normalizes foreground observations to no background grant.
        host = {**value, 'computePermission': (
            'granted' if not value['foreground'] and value['computePermission'] == 'granted' else 'denied')}
        response = json.dumps({
            'v': 1, 'observationRevision': value['revision'], 'host': host,
            'nativeHost': {'available': 1, 'clockFailed': 0},
            'closed': False, 'blocked': False,
        }).encode()
        self.send_response(200)
        self.send_header('Content-Length', str(len(response)))
        self.end_headers()
        self.wfile.write(response)


fixture = r'''
@main struct BackgroundFixture {
  static func startup(_ origin: String, _ scenario: String) -> String {
    let queue = DispatchQueue(label: "engine-startup-fixture")
    var lost = false
    let lifecycle = EngineLifecycle(queue: queue, updateNative: { _, _ in }, changed: {}, lostServer: { lost = true })
    queue.sync {
      lifecycle.observe(foreground: scenario != "warm")
      lifecycle.runtime(baseUrl: origin + "/" + scenario, token: "synthetic")
    }
    defer { queue.sync { lifecycle.runtime(baseUrl: nil, token: nil) } }
    let deadline = DispatchTime.now() + 25
    while DispatchTime.now() < deadline {
      let outcome: String? = queue.sync {
        if lost { return "lost" }
        let state = lifecycle.status()
        guard let revision = state["revision"] as? Int,
              state["acknowledgedRevision"] as? Int == revision else { return nil }
        if !lifecycle.foreground {
          lifecycle.observe(foreground: true)
          return nil
        }
        return "ack"
      }
      if let outcome { return outcome }
      Thread.sleep(forTimeInterval: 0.01)
    }
    return "deadline"
  }

  static func main() throws {
    if CommandLine.arguments.count == 3 {
      print(startup(CommandLine.arguments[1], CommandLine.arguments[2]))
      return
    }
    let queue = DispatchQueue(label: "engine-background-fixture")
    let lifecycle = EngineLifecycle(queue: queue, updateNative: { _, _ in }, changed: {}, lostServer: {})
    func phase(_ name: String, _ change: () -> Void) throws {
      queue.sync(execute: change)
      let deadline = Date().addingTimeInterval(5)
      while Date() < deadline {
        let state = queue.sync { lifecycle.status() }
        if let revision = state["revision"] as? Int,
           state["acknowledgedRevision"] as? Int == revision {
          let data = try JSONSerialization.data(withJSONObject: ["name": name, "revision": revision])
          print(String(decoding: data, as: UTF8.self))
          return
        }
        Thread.sleep(forTimeInterval: 0.01)
      }
      throw NSError(domain: "background-fixture", code: 1)
    }
    try phase("background-idle") { lifecycle.runtime(baseUrl: CommandLine.arguments[1], token: "synthetic") }
    try phase("pip") { lifecycle.observe(pictureInPicture: true) }
    try phase("both") { lifecycle.observe(continued: true) }
    try phase("continued-survives-pip-stop") { lifecycle.observe(pictureInPicture: false) }
    try phase("both-again") { lifecycle.observe(pictureInPicture: true) }
    try phase("pip-survives-continued-stop") { lifecycle.observe(continued: false) }
    try phase("neither") { lifecycle.observe(pictureInPicture: false) }
    try phase("audio") { lifecycle.observe(backgroundAudio: true, backgroundLocation: false) }
    try phase("audio-and-location") { lifecycle.observe(backgroundAudio: true, backgroundLocation: true) }
    try phase("location-survives-audio-stop") { lifecycle.observe(backgroundAudio: false, backgroundLocation: true) }
    try phase("enhanced-off") { lifecycle.observe(backgroundAudio: false, backgroundLocation: false) }
    try phase("audio-and-pip") {
      lifecycle.observe(backgroundAudio: true, backgroundLocation: false)
      lifecycle.observe(pictureInPicture: true)
    }
    try phase("pip-survives-audio-stop") { lifecycle.observe(backgroundAudio: false, backgroundLocation: false) }
    try phase("audio-and-pip-again") { lifecycle.observe(backgroundAudio: true, backgroundLocation: false) }
    try phase("audio-survives-pip-stop") { lifecycle.observe(pictureInPicture: false) }
    try phase("audio-and-continued") { lifecycle.observe(continued: true) }
    try phase("continued-survives-audio-stop") { lifecycle.observe(backgroundAudio: false, backgroundLocation: false) }
    try phase("location-and-continued") { lifecycle.observe(backgroundAudio: false, backgroundLocation: true) }
    try phase("location-survives-continued-stop") { lifecycle.observe(continued: false) }
    try phase("all-off") { lifecycle.observe(backgroundAudio: false, backgroundLocation: false) }
    try phase("voice-call") { lifecycle.observe(voiceCall: true) }
    try phase("voice-call-and-pip") { lifecycle.observe(pictureInPicture: true) }
    try phase("voice-call-survives-pip-stop") { lifecycle.observe(pictureInPicture: false) }
    try phase("voice-call-off") { lifecycle.observe(voiceCall: false) }
    try phase("foreground") { lifecycle.observe(foreground: true) }
    try phase("background-again") { lifecycle.observe(foreground: false) }
    queue.sync { lifecycle.runtime(baseUrl: nil, token: nil) }
  }
}
'''

server = ThreadingHTTPServer(('127.0.0.1', 0), Peer)
thread = threading.Thread(target=server.serve_forever, daemon=True)
thread.start()
try:
    with tempfile.TemporaryDirectory(prefix='dsh-engine-background-') as temporary:
        temporary = Path(temporary)
        swift = temporary / 'check.swift'
        executable = temporary / 'check'
        swift.write_text('import Foundation\n' + production + fixture)
        compiler = ['xcrun', 'swiftc']
        runner = []
        if args.simulator:
            compiler = ['xcrun', '--sdk', 'iphonesimulator', 'swiftc',
                        '-target', f'{platform.machine()}-apple-ios15.0-simulator']
            runner = ['xcrun', 'simctl', 'spawn', args.simulator]
        subprocess.run([*compiler, '-swift-version', '5', '-parse-as-library', str(swift), '-o', str(executable)], check=True)
        command = [*runner, str(executable), f'http://127.0.0.1:{server.server_port}']
        run = subprocess.run(command, check=True, text=True, capture_output=True, timeout=60)

        # #4445: two 4 s timeouts plus the 1 s retry can restart a slow but
        # healthy engine. Both legs of the initial handshake can stall.
        expected = {'slow-auth': 'ack', 'slow-post': 'ack', 'warm': 'lost', 'offline': 'lost'}

        def check_startup(scenario):
            start = time.monotonic()
            outcome = subprocess.check_output([*command, scenario], text=True, timeout=30).strip()
            print(f'{scenario}: {outcome} after {time.monotonic() - start:.1f}s')
            return outcome

        with ThreadPoolExecutor(max_workers=len(expected)) as pool:
            outcomes = dict(zip(expected, pool.map(check_startup, expected)))
        assert outcomes == expected, (outcomes, expected)
        print('PASS: lifecycle startup and recovery', outcomes)
    seen = [json.loads(line) for line in run.stdout.splitlines()]
    assert len(seen) == 26, 'all source transitions must be acknowledged'
    granted = {
        'pip', 'both', 'continued-survives-pip-stop', 'both-again', 'pip-survives-continued-stop',
        'audio', 'audio-and-location', 'location-survives-audio-stop', 'audio-and-pip',
        'pip-survives-audio-stop', 'audio-and-pip-again', 'audio-survives-pip-stop',
        'audio-and-continued', 'continued-survives-audio-stop', 'location-and-continued',
        'location-survives-continued-stop',
        'voice-call', 'voice-call-and-pip', 'voice-call-survives-pip-stop',
    }
    for step in seen:
        post = posts[step['revision']]
        allowed = step['name'] in granted
        assert post['computePermission'] == ('granted' if allowed else 'denied'), step['name']
        assert post['foreground'] == (step['name'] == 'foreground'), step['name']
        assert post['operation'] == 'host'
    print('PASS: 26 production lifecycle messages preserve independent PiP/continued/audio/location/voiceCall sources')
finally:
    server.shutdown()
    server.server_close()
