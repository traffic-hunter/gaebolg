// Copyright 2026 traffic-hunter
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package config reads the settings file of a Gaebolg server, a YAML document, into a
// gaebolg.Config. Only the gaebolg command uses it; a program that embeds the server fills
// in gaebolg.Config itself.
//
// Every key is optional, and a key that is not there keeps the server's default:
//
//	addr: ":61613"
//	websocket:              # serve STOMP over WebSocket at this path instead of plain TCP
//	  path: /stomp          # (default "/")
//	tls:                    # speak TLS with this certificate and key, both PEM files
//	  cert-file: /etc/gaebolg/tls.crt
//	  key-file: /etc/gaebolg/tls.key
//	auth:                   # let in only clients that CONNECT with this login and passcode
//	  login: app
//	  passcode: s3cret
//	stomp:
//	  max-frame-size: 1048576
//	  connect-timeout: 10s  # durations take a unit, or "off"
//	  heartbeat-send: 1s
//	  heartbeat-receive: 1s
//	  max-subscriptions: 1000
//	dispatch:
//	  max-pending-bytes: 0  # 0 is no limit
//	  resume-pending-bytes: 0
//	log:
//	  level: info           # debug, info, warn or error
//	  format: text          # text or json
//	monitor:                # serve the server's state as JSON over HTTP
//	  addr: 127.0.0.1:7777  # (default 127.0.0.1:7777)
//	  token: s3cret         # bearer token every request must carry; with it, the
//	                        # monitor also changes settings and queues while the
//	                        # server runs
//
// GAEBOLG_AUTH_LOGIN, GAEBOLG_AUTH_PASSCODE and GAEBOLG_MONITOR_TOKEN, when set in the
// environment, win over auth.login, auth.passcode and monitor.token, so the secrets can stay
// out of the file. The first two work without an auth block; the token needs a monitor block.
//
// A key the package does not know is an error, so a misspelt key does not go unnoticed.
package config
