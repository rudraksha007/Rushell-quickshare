pragma Singleton
import QtQuick
import Quickshell
import Quickshell.Io

QtObject {
    id: qs

    property bool connected: false
    property bool visible: true
    property var notifiedIds: ({})

    function toggleVisible() {
        setVisible(!qs.visible);
    }

    function setVisible(val) {
        sendCommand({ cmd: "set_visible", visible: Boolean(val) });
    }

    function respondTransfer(transferId, accept) {
        sendCommand({ cmd: accept ? "accept_transfer" : "decline_transfer", id: transferId });
    }

    function sendCommand(payload) {
        let proc = cmdComponent.createObject(qs, {
            payloadJson: JSON.stringify(payload)
        });
        if (proc) {
            proc.running = true;
        }
    }

    function notifyIncoming(tr) {
        if (!tr || !tr.id || qs.notifiedIds[tr.id]) {
            return;
        }
        let next = Object.assign({}, qs.notifiedIds);
        next[tr.id] = true;
        qs.notifiedIds = next;

        let peer = tr.peer_name || "Nearby Device";
        let files = Array.isArray(tr.files) && tr.files.length > 0
            ? tr.files.join(", ")
            : (tr.preview || "Incoming file(s)");
        let pin = tr.pin_code ? (" (PIN: " + tr.pin_code + ")") : "";
        let summary = "Quick Share from " + peer + pin;

        let proc = notifyActionComponent.createObject(qs, {
            transferId: tr.id,
            summaryText: summary,
            bodyText: files
        });
        if (proc) {
            proc.running = true;
        }
    }

    function handleTransferEvent(tr) {
        if (!tr || !tr.id) return;
        if (tr.kind === "inbound" && tr.state === "WaitingForUserConsent") {
            notifyIncoming(tr);
        } else if (tr.state === "Finished" || tr.state === "Cancelled" || tr.state === "Rejected" || tr.state === "Disconnected") {
            if (qs.notifiedIds[tr.id]) {
                let next = Object.assign({}, qs.notifiedIds);
                delete next[tr.id];
                qs.notifiedIds = next;
            }
            if (tr.kind === "inbound" && tr.state === "Finished") {
                let peer = tr.peer_name || "Nearby Device";
                let files = Array.isArray(tr.files) && tr.files.length > 0 ? tr.files.join(", ") : "Transfer complete";
                let doneProc = notifyDoneComponent.createObject(qs, {
                    summaryText: "Quick Share received from " + peer,
                    bodyText: files
                });
                if (doneProc) doneProc.running = true;
            }
        }
    }

    function handleEventLine(line) {
        let trimmed = (line || "").trim();
        if (!trimmed) return;
        try {
            let ev = JSON.parse(trimmed);
            if (ev.event === "disconnected") {
                qs.connected = false;
                return;
            }
            if (ev.event === "snapshot") {
                qs.connected = true;
                if (typeof ev.visible === "boolean") qs.visible = ev.visible;
                if (Array.isArray(ev.transfers)) {
                    for (let i = 0; i < ev.transfers.length; i++) {
                        handleTransferEvent(ev.transfers[i]);
                    }
                }
            } else if (ev.event === "state") {
                qs.connected = true;
                if (typeof ev.visible === "boolean") qs.visible = ev.visible;
            } else if (ev.event === "transfer" && ev.transfer) {
                qs.connected = true;
                handleTransferEvent(ev.transfer);
            }
        } catch (e) {
            // Ignore malformed lines
        }
    }

    property Process subProc: Process {
        running: true
        command: [
            "python3", "-u", "-c",
            `
import json, os, socket, sys, time
rt = os.environ.get("XDG_RUNTIME_DIR") or "/tmp"
sock_path = os.path.join(rt, "rushell-quickshare.sock")
while True:
    if not os.path.exists(sock_path):
        print(json.dumps({"event": "disconnected"}), flush=True)
        time.sleep(2)
        continue
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.connect(sock_path)
            s.sendall(b'{"cmd":"subscribe"}\\n')
            buf = b""
            while True:
                chunk = s.recv(4096)
                if not chunk:
                    break
                buf += chunk
                while b"\\n" in buf:
                    line, buf = buf.split(b"\\n", 1)
                    if line.strip():
                        print(line.decode("utf-8", errors="replace"), flush=True)
    except Exception:
        pass
    print(json.dumps({"event": "disconnected"}), flush=True)
    time.sleep(2)
`
        ]
        stdout: SplitParser {
            onRead: line => qs.handleEventLine(line)
        }
    }

    property Component cmdComponent: Component {
        Process {
            id: cmdProc
            property string payloadJson: "{}"
            command: [
                "python3", "-c",
                `
import os, socket, sys
rt = os.environ.get("XDG_RUNTIME_DIR") or "/tmp"
sock_path = os.path.join(rt, "rushell-quickshare.sock")
if not os.path.exists(sock_path):
    sys.exit(1)
with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
    s.settimeout(3.0)
    s.connect(sock_path)
    s.sendall((sys.argv[1] + "\\n").encode("utf-8"))
    s.recv(4096)
`,
                cmdProc.payloadJson
            ]
            onExited: cmdProc.destroy()
        }
    }

    property Component notifyActionComponent: Component {
        Process {
            id: nProc
            property string transferId: ""
            property string summaryText: ""
            property string bodyText: ""
            command: [
                "notify-send",
                "--app-name=Quick Share",
                "--action=accept=Accept",
                "--action=decline=Decline",
                "--wait",
                nProc.summaryText,
                nProc.bodyText
            ]
            stdout: StdioCollector {
                onStreamFinished: {
                    let act = text.trim();
                    if (act === "accept") {
                        qs.respondTransfer(nProc.transferId, true);
                    } else if (act === "decline") {
                        qs.respondTransfer(nProc.transferId, false);
                    }
                }
            }
            onExited: nProc.destroy()
        }
    }

    property Component notifyDoneComponent: Component {
        Process {
            id: dProc
            property string summaryText: ""
            property string bodyText: ""
            command: [
                "notify-send",
                "--app-name=Quick Share",
                dProc.summaryText,
                dProc.bodyText
            ]
            onExited: dProc.destroy()
        }
    }
}
