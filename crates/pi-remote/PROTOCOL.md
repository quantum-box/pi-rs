# Remote protocol, version 1

How a phone operates pi-rs on its owner's Mac. The phone and the Mac each
connect out to Tachyon Realtime. Everything between them is sealed end to end;
the server sees the size and time of frames, never a conversation, a command,
a folder or a file name.

`pi-remote` is a separate pi-rs extension. Upstream Pi has no counterpart.

## Accounts and tickets

`https://api.n1.tachy.one/v1/ai/remote-hosts`, with the signed-in user's
`Authorization: Bearer` and `x-operator-id` headers.

- `GET` answers `{"enabled": bool, "hosts": [{"id", "label", "public_key",
  "last_connected_at", "clients": [{"id", "label", "public_key",
  "created_at"}]}]}`. `enabled: false` means the tenant cannot use this yet.
- `POST` takes one of:
  - `{"action":"register","label","public_key"}` (Mac)
  - `{"action":"unregister","host_id"}`
  - `{"action":"pair","host_id","label","public_key"}` (Mac, after the owner agreed)
  - `{"action":"unpair","host_id","client_id"}`
  - `{"action":"ticket","host_id","role":"host"|"client"|"pairing","public_key"}`;
    `public_key` is omitted for `pairing`.

  and answers `{"host": {...}|null, "ticket": {"ticket","expires_at"}|null}`.

Keys are X25519 public keys as 64 lowercase hexadecimal digits. A ticket works
once, for 60 seconds.

## Socket

`wss://tachyon-realtime.txcloud.app/v1/realtime/channels/connect` with the
header `x-realtime-ticket: <ticket>`. Never put the ticket in the URL.
Refusals: 401 ticket, 409 the Mac is offline, 429 too many phones.

Text messages come from the relay. The first is `{"type":"ready","expires":ms}`.
Send the text `ping` every 25 seconds; the relay answers `pong`. No answer for
60 seconds means the connection is gone. Binary messages are frames of the
other device. A phone's frame is one Noise message of at most 65,535 bytes. The
Mac's side carries a 4 byte big-endian peer number before it, and also receives
`{"type":"joined","peer","role","key"}` and `{"type":"left","peer"}`, and may
send `{"type":"drop","peer"}`.

Close codes: 4001 the Mac went offline, 4002 replaced by a newer process on the
Mac, 4003 renew with a new ticket, 4004 no longer allowed.

## Encryption

[Noise](https://noiseprotocol.org/noise.html) revision 34. The phone is the
initiator. The prologue is the ASCII text `pi-remote-v1`.

- Pairing: `Noise_XXpsk3_25519_ChaChaPoly_SHA256`. The 32 byte pre-shared key
  comes from the QR code. The payload of the third message is
  `{"label":"<phone name>"}`. Other payloads are empty.
- Every later connection: `Noise_KK_25519_ChaChaPoly_SHA256` with the two
  registered keys. Payloads are empty.

After the handshake, one JSON message is cut into chunks of at most 65,000
bytes. Each chunk is sealed on its own as `flag || chunk`; flag `1` means more
follows, `0` ends the message. A message is at most 8 MiB. A frame that does not
open ends the connection.

## Pairing

`pi-remote pair` shows a QR code that is good for 5 minutes and one phone:

```
tachyon-ai://pi-remote?v=1&host=<host id>&key=<Mac public key>&secret=<base64url, 32 bytes>
```

1. The phone gets a `pairing` ticket for `host` and opens the socket.
2. After the handshake it checks that the Mac's static key equals `key`.
3. Both sides show the same 6 digits: the first 4 bytes of the handshake hash,
   big-endian, modulo 1,000,000, padded with zeros.
4. The owner confirms on the Mac. The Mac registers the phone and sends
   `{"type":"paired","label":"<Mac name>"}` or `{"type":"refused"}`.
5. The phone stores the Mac's id, key and label with its private key, and
   connects again as a `client`.

## Messages

The phone sends `{"id":"<uuid>","method":"...","params":{...}}`. The Mac answers
`{"id","result":{...}}` or `{"id","error":{"code","message"}}`. After a lost
connection the phone repeats an unanswered request with the same `id`; the Mac
runs an `id` once and repeats its answer. It remembers the last 512 ids of each
phone while the background process lives. Error codes: `invalid`, `not_found`,
`busy`, `restarted`, `failed`.

Host ids match `rh_[0-9a-z]{26}`. The phone refuses a QR code with an unknown,
missing or repeated name.

`hello` tells `instance`, a string that changes when the background process
restarts. If it changed, the phone must not repeat `session.prompt`,
`session.create` or `approval.answer`. It reads the session again and asks the
person to check.

| Method | Params | Result |
| --- | --- | --- |
| `hello` | `{"protocol":1}` | `{"protocol":1,"instance","label","version","folders":[{"path","name"}]}` |
| `sessions.list` | `{}` | `{"sessions":[Session]}`, newest first, at most 100 |
| `session.open` | `{"session","epoch"?,"after"?}` | see below |
| `session.close` | `{"session"}` | `{}` |
| `session.create` | `{"folder","text"}` | `{"session":"<session id>"}`; `folder` is a `path` from `hello` |
| `session.prompt` | `{"session","text"}` | `{"queued":bool}`; while a turn runs the text steers it |
| `session.abort` | `{"session"}` | `{}` |
| `models.list` | `{"session"}` | `{"models":[{"provider","id","name"}],"current":{"provider","id"}}` |
| `session.model` | `{"session","provider","id"}` | `{}`; `busy` while a turn runs |
| `approval.answer` | `{"session","approval","decision":"allow_once"\|"allow_session"\|"deny","verified":bool}` | `{}`; `not_found` when it was already answered |
| `session.diff` | `{"session"}` | `{"diff":"<unified diff>","truncated":bool}` of the working folder |

`Session` is `{"id","title","folder","folder_name","updated_at":ms,"state":"idle"|"running"|"waiting","in_terminal":bool}`.

`session.open` subscribes to one session and answers
`{"session":Session,"epoch","seq","reset":bool,"items":[Item],"events":[Event],"approvals":[Approval],"model":{"provider","id"}|null}`.
With `reset: true`, replace everything with `items`. With `reset: false`, `items`
is empty and `events` continues after `after`. Only the opened session sends
events. Opening another session closes the first. `epoch` is a string.

Events are `{"event":{...},"session","epoch","seq"}`. `seq` grows by one per
session. A gap, or another `epoch`, means: open again.

- `{"type":"item","item":Item}` adds the item, or replaces the one with its `id`.
- `{"type":"append","id","text"}` adds text to the end of an item's `text`, or of
  a tool's `output`.
- `{"type":"state","state"}`
- `{"type":"approval","approval":Approval}`
- `{"type":"approval_done","id","decision":"allowed"|"denied"|"expired","by":"phone"|"terminal"|"system"}`
- `{"type":"model","provider","id"}`

`{"event":{"type":"sessions"}}` without a session says that the list changed.

`Item` has `id`, `kind`, and by kind:

- `user`: `text`
- `assistant`: `text` (Markdown), `done`
- `tool`: `name`, `title` (one line), `status` (`running`, `done`, `failed`,
  `denied`), `output` (text, may be cut), `diff` (unified diff or null)
- `notice`: `text`, `level` (`info`, `error`)

`Approval` is `{"id","tool","title","detail","diff":text|null,"folder","complete":bool,"can_allow_session":bool,"expires_at":ms}`.
`detail` is the full command or arguments. When `complete` is false the Mac
could not send all of it and refuses `allow_*`; only `deny` works.
`can_allow_session` is true only for an `edit` or `write` inside the session's
folder. Links are followed, and Git's own `.git` directory does not count as
inside. `allow_session` covers later changes of that kind and nothing else.

A message that starts with a `/` command is refused with `invalid`: an
extension's command runs its own code, which no approval covers. Paths and
`/skill:` are ordinary messages.

## Approval

The phone may enable an allow button only after the person could see all of
`detail` and `diff`, and sends `verified: true` only after Face ID, Touch ID or
the passcode succeeded within the last 5 minutes. The Mac refuses `allow_*`
without it. The Mac trusts a paired phone to tell the truth here.

Words from the phone make tools ask from the moment they arrive. Only a turn
typed on the Mac ends that, and only once nothing the phone said can still be
waiting to run, also after a failed run or a restart.

The terminal shows the same question with "No" selected, and the first answer
counts. When a call is too long to show there, the other choice says so; the
phone shows all of it.

## On the Mac

- The background process (`pi-remote serve`) holds the keys and the connection.
  It listens on `remote/hub.sock` in the agent directory, for this user only.
- Beside each open terminal session, pi-rs runs this extension as a session
  service. It reports events to the background process and carries out what the
  phone asks. The terminal's worker stays the only writer of the session file.
- For a session that no terminal has open, the background process runs
  `pi --mode rpc --acp-permissions`. It ends 10 seconds after its last use, or
  at once when a terminal wants the session. While it works, the session file
  is locked and the terminal cannot open it.
- `remote/asks/` has one file for each session in which tools must ask. It is
  written before pi-rs hears what the phone said. A `before_tool` hook reads it.
  An `input` hook removes it when the person at the Mac starts a turn and
  nothing of the phone can still be waiting. If the file or the session cannot
  be read, tools ask. Without a terminal to ask in, they are refused.
- Hooks run in the order in which extensions are loaded. An extension that
  rewrites tool calls belongs before this one, or it changes what was allowed.
- The hook that asks belongs to this extension. Opening a session with
  `--no-extensions`, or after removing the extension, opens it without asking.
