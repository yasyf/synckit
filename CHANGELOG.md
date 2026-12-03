# Changelog

All notable changes to this project are documented here.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- An `unavailable` `consent.request` answer carries `why`, naming each peer
  the routed walk skipped and the reason, such as
  `no peer could approve consent: yasyf@forge unreachable; yasyf@home locked`.
  Before, an unreachable peer and a locked one gave the same bare
  `unavailable`, so a consumer could not tell a tailnet outage from nobody at
  the Mac.
- A phone approver for attesting consent. `consent.request` takes optional
  `phones` (`[{name, node_id, push_token, transport_key}]`); once no Mac
  approves, synckitd parks the request under a random id, sends a
  time-sensitive APNs push naming only the Mac, serves
  `GET`/`POST /cc-sudo/phone/requests/<id>` on its tailnet address over the
  Mac's tailnet certificate to that one tailnet node and only under requests
  signed by its transport key, and returns the phone's signature
  `signed_by` its name. A denial is final; no answer within the window is
  `unavailable`. Verdict-only asks never reach a phone. The APNs provider key
  and `apns.json` live in `~/.config/synckit/apns/`, never in a repo.

### Changed

- `consent.request` takes optional `approvers`: when present, the routed walk
  offers argv and nonce only to those mesh peers, so a registered peer the
  requester never enrolled sees nothing.

## [0.51.0] - 2026-10-28

### Removed

- The reconcile tick no longer drains a helper whose `Health.Build` differs
  from its installed binary's `--version`. A helper is replaced only by its
  consumer's own `Client.Ensure`, the next time the consumer's CLI calls it,
  so its LaunchAgent and its process have one owner.

## [0.50.0] - 2026-10-28

### Changed

- **synckitd no longer renders consumer helper LaunchAgents.** Each consumer
  owns its helper through daemonkit's `Client.Ensure`, with
  `daemonkit.Installed(<PATH alias>, version)` as the program, the same way it
  already does on Linux. synckit still derives each helper's label and socket,
  records the label, and removes the helper's agent on uninstall or when its
  manifest is gone. The reconcile tick still drains a helper whose build differs
  from its installed binary's `--version`, so an upgrade reaches it even before
  the consumer's CLI next runs.
- **The reconcile agent runs from synckitd's `PATH` alias**, and each tick runs
  `Client.Ensure` on the serve daemon with its own version. Ensure does nothing
  at the same build and replaces serve after an upgrade.
- Builds against daemonkit 0.36.0.

### Removed

- The staged copy of synckitd under the mesh's `bin` directory, and the tick's
  comparison of that copy with the installed synckitd. A copy an earlier
  version staged stays on disk, unused.
- The tick's comparison of each helper plist with what install would render,
  since install renders none.

## [0.49.0] - 2026-10-28

### Changed

- The reconcile tick replaces a resident helper that serves a build other
  than its installed binary's. It reads the helper's `Health.Build` and runs
  the binary's `--version`, and both report the same `version.Running` string.
  On a mismatch it drains the helper, and launchd relaunches it from the `PATH`
  alias its plist names. After a `brew upgrade`, the helper runs the new build
  within one 15-minute tick.
- The reconcile tick decides synckitd itself was upgraded by comparing its own
  version with the installed synckitd's `--version`, instead of hashing both
  binaries. The staged copy keeps the source's modification time, so a dev
  build reports the same version from either path.

### Removed

- Agent plists no longer carry `SYNCKIT_PROGRAM_SHA256`. A build's identity is
  its version string, never a hash of the file. A helper plist that differs
  from what install would render, such as one naming an old path, still makes
  the tick re-run `synckitd install`.

## [0.48.0] - 2026-10-28

### Changed

- A consumer helper's LaunchAgent now names the binary's `PATH` alias, such as
  `/opt/homebrew/bin/cookiesync`, instead of the file that alias links to. A
  Homebrew upgrade deletes the versioned Caskroom bundle
  (`/opt/homebrew/Caskroom/cookiesync/<ver>/CookieSync.app/...`) but keeps the
  alias, so launchd can always relaunch the helper. synckit no longer stages a
  copy of an unbundled helper under the mesh's `bin` directory. Builds against
  daemonkit 0.35.4, which accepts a symlinked program.

### Fixed

- The reconcile tick re-runs `synckitd install` when a consumer helper's
  LaunchAgent plist no longer matches the one install would render, then
  reconciles as usual. After an upgrade the alias names new bytes, so the
  plist's program digest changes, and within one 15-minute tick launchd
  reloads the helper onto the new build. The consumer's cask no longer has to
  rerun its own install. A helper whose binary is gone from `PATH`, or whose
  plist was never installed, is left alone.

## [0.47.0] - 2026-10-27

### Changed

- **Any process running as the same user can connect to synckitd.**
  synckitd builds against daemonkit 0.35.1, which drops peer
  verification: the serve daemon, the rpc socket, and the ssh and sync
  transports no longer check a peer's or spawned child's code signature or
  user ID. The serve daemon's staged copy is now keyed by the build's version
  string instead of a SHA-256 of the binary, and `synckitd install` no longer
  asks launchd about a serve daemon that already reports this build. The first
  install after upgrading stops the old serve daemon with SIGTERM, because it
  speaks the older wire protocol.
- Builds with Go 1.26.10 for GO-2026-6604 and GO-2026-6809.

## [0.46.0] - 2026-10-27

### Fixed

- **A long-running serve daemon keeps spawning as the user's process count
  grows.** synckitd now builds against daemonkit 0.32.3. daemonkit 0.23.0
  lowered `RLIMIT_NPROC` for each spawn and then failed to restore it, because
  macOS had already clamped the hard limit launchd hands agents from 16000 to
  10666. The soft limit stayed at the first spawn's process count plus 400, so
  once the user's processes passed it, every spawn from `synckitd serve`
  failed with `EAGAIN` until the daemon restarted. The first `synckitd install`
  after upgrading re-applies the serve daemon's plist once, because daemonkit
  now writes `PATH` into it.

## [0.45.0] - 2026-10-23

### Added

- **`synckitd status` names the daemon's build.** The `status` RPC reply
  carries a `version` field, and `synckitd status` prints
  `daemon: running <version>`. When that build differs from the `synckitd`
  running the command, the line reads
  `daemon: running <old>, but the installed synckitd is <new>`, and a daemon
  too old to report a version shows up as `an unversioned build`.

## [0.44.0] - 2026-10-23

### Fixed

- **An upgraded synckitd restages its own agents.** launchd runs staged copies
  of synckitd, and `brew upgrade` replaced only the copy on `PATH`, so the old
  daemon kept serving until someone ran `synckitd install` by hand. The
  reconcile tick now compares its own bytes with the `synckitd` on `PATH`. When
  they differ, it starts that binary's `install` in a session of its own and
  exits, which restages and restarts the serve daemon and every agent within
  15 minutes of an upgrade. Builds before this one still need one manual
  `synckitd install` to pick it up.

## [0.43.0] - 2026-10-19

### Added

- **`hostregistry.SSHError.Exited` reports whether ssh exited with a status**:
  a remote non-zero exit or ssh's own 255. A local signal death, a refused
  spawn, and a run whose only reported failure was stdin delivery or its
  output all report false.

### Changed

- **A relay leg that fails at ssh stays fatal.** The router's relay leg was
  documented to fail over on ssh's exit 255. It matched an exit-255
  `*exec.ExitError`, which `ExecSSH` does not return over its daemonkit
  runner, so the failover never fired. The dead check is gone, and only a
  timed-out relay leg or an explicit `unavailable` reply moves to the next
  candidate. A 255 cannot tell a refused connection from a session dropped
  after the peer prompted, so failing over could ask a second person after the
  first one's answer was lost.

### Fixed

- **A consent probe that failed on this host now fails the request instead of
  reading as an offline peer.** The router skipped any candidate whose
  liveness probe returned a `*hostregistry.SSHError`, including one where the
  local spawn was refused before ssh ran. A resident whose descriptor table
  had grown past `OPEN_MAX` (10240) got `EBADF` from
  `posix_spawn_file_actions_adddup2` on every spawn. Every routed consent then
  answered `unavailable`, and the cause was lost. A probe now routes around
  only when it timed out or its ssh exited with a status. A refused spawn, a
  signal death of ssh itself, or a stdin or output failure fails the request
  with its cause. A local kill that a connected ssh turns into its own exit
  255 still routes around. A peer that is offline, locked, screen-shared, or
  slow still routes around. `consent.ProbeRoutesAround` callers get the same
  split, and a test fake that wraps `*exec.ExitError` must wrap
  `*daemonkit.ExitError`, the type `ExecSSH` returns.

## [0.42.0] - 2026-10-17

### Added

- **`hostregistry.RegisteredPath(name)` returns where `synckitd
  register` installs a consumer's manifest**, `<ManifestsDir>/<name>.json`, and
  `hostregistry.ManifestsDir()` returns the directory synckitd discovers
  manifests in. A consumer can read its own registration with
  `manifest.Load` without copying Synckit's `manifests` layout. Both resolve
  under `$XDG_CONFIG_HOME/synckit`, or `~/.config/synckit` when it is unset.
  `register`, `unregister`, and discovery now use them, so the daemon and its
  consumers share one definition of the path. `RegisteredPath` refuses
  a name that is not a plain file base name, the same guard `register` and
  `unregister` applied before.
- **`syncservice.WatchItem.WatchNames` narrows a watch to named entries.** When
  the new `watch_names` list is set, synckitd watches each `WatchDirs` directory
  without its subdirectories, and neither the 30-second sweep nor the
  new-subdirectory fast path lists or descends into them. The item fires only
  for an event on an entry directly inside the directory whose base name is in
  `WatchNames`. A create, write, remove, or rename over a named entry fires at
  once. An event on the declared path itself and a queue overflow fire as
  before, and another item's recursive watch of the same directory is
  unaffected. A consumer such as cc-inbox can declare `WatchDirs: [home]` with
  `WatchNames: [inbox.db, inbox.db-wal]` instead of watching all of `home`,
  including a `blobs` directory that held 9,913 files on one host. A synckitd
  without this release decodes `List` with a plain `json.Unmarshal`, ignores
  `watch_names`, and keeps watching the directories recursively, so a consumer
  and the daemon can upgrade in either order.

### Changed

- **`watchbackend.Run` takes `map[string]watchbackend.Target`** in place of
  `map[string][]string`. `Target.Dirs` holds the old dirs and `Target.Names`
  carries `WatchNames`. A direct caller wraps each id's dirs as
  `watchbackend.Target{Dirs: dirs}`.

## [0.41.2] - 2026-10-15

### Changed

- **A peer that stays down no longer costs an export and a durable rewrite per
  kick.** A kick that arrived while a delivery worker waited out a restart, a
  pause, or a backoff exported the consumer and restaged the pending change at
  once. On one host the two `cci` lanes rewrote a 9.8 MB snapshot every few
  seconds for peers that never acknowledged it. The kick now only marks the
  worker dirty, and the attempt that ends the wait exports and stages the latest
  revision once. Attempts run when they did before, the peer still receives the
  latest revision, and acknowledgements, the supersede compare-and-swap, and
  crash recovery are unchanged. A `daemon.Harness` test that kicked a paused
  peer and waited for the restage must now end the wait, for example with a
  local network change.

## [0.41.1] - 2026-10-11

### Fixed

- `artifact`, and every package that imports it such as `syncservice` and
  `delivery`, builds on Linux again. Off macOS, both batch syncs use
  `File.Sync`; `F_FULLFSYNC` stays macOS-only. cc-inbox imports these packages
  and runs its CI on Linux.

## [0.41.0] - 2026-10-11

### Added

- **`synckitd host add` enrolls consumer identities.** A consumer that
  implements `syncservice.Enroller` serves `synckit.syncservice.identity.v1` and
  `synckit.syncservice.enroll.v1`. After registering a host, `host add` reads the
  peer consumer's identity over the pinned SSH bridge and pins it in the local
  consumer with `Enroll`, then runs `synckitd host enroll <self>` on the peer
  after its services install, so the peer pins this host too. `host enroll
  <user@node>` re-runs the step for an already registered host. A consumer
  without the methods, or a peer that cannot answer, prints a `WARN` step and
  does not fail the add. An unreachable first address falls over to the host's
  next registered address. The identity travels as
  base64 bytes and holds at most 64 KiB of JSON.
- The deliverer tests now drive a delta chain through `Fence`: two deltas apply on
  their base, and a receiver that lost its receipt gets `NeedSnapshot` and then the
  re-staged snapshot.

## [0.40.0] - 2026-10-04

### Added

- **`meshtrust` trusts the owner's own tailnet devices.** `TrustedPeer` now
  also admits every peer logged in as this machine's tailnet user, so a phone or
  tablet on the owner's tailnet reaches a meshtrust daemon without joining the
  mesh registry. Tagged nodes, share recipients' nodes, and other users' nodes,
  shared-in nodes included, stay untrusted, and a tagged machine recognises no owner devices.
  `Mesh.Devices` lists them by MagicDNS name. Device names never become trusted
  origins.
- **`artifact` stores large sync payloads by content address.**
  `Open` takes a per-service store under `ServiceRoot(serviceID)` and holds its
  `store.lock` until `Close`. Blobs and encoded manifests are at most 1 MiB.
  `Put` splits content into fixed 1 MiB chunks and reuses unchanged chunks.
  `PutGroup`, `Closure`, `Complete`, and `Verify` work over whole root closures.
  `Has` reports which supplied digests are missing. `SetPins`
  and `GC` keep pinned closures and sweep the rest after `GCGrace`, except for
  descendants of retained manifests. Batches ship
  as zstd-compressed SKP1 packs with at most 32 MiB of uncompressed object bytes,
  split into parts of at most 1 MiB; `CommitBatch` checks
  every object's kind, digest, and size and stores nothing when any check fails.
  Each object stays marked under `unsynced/` until its bytes are durable, and
  every reader, including an `OpenReadOnly` reader in another process, treats a
  marked object as missing. A failed rollback leaves its marks in place; the
  next `Open` or `GC` makes those objects durable and clears the marks.
  `Register` serves the store over RPC, and on every `batch.begin` and
  `batch.put` the receiver checks its own live network state before writing.
- **`netpolicy` gates bulk transfer on network cost.** On macOS,
  `NewMonitor` reads the default path through Network.framework. `Monitor` reports
  whether this host's route is connected, expensive, constrained, cellular, or
  manually marked metered, and `Evaluate` allows a transfer only when both ends
  are unrestricted. `synckitd net status [--json]` prints the local state and
  each mesh peer's verdict or error. `synckitd net metered on|off` sets the manual
  persisted override for every network the host joins; `off` clears only that
  override.
- **`netpolicy` catches a restriction that clears between two reads.**
  `State.RestrictedEpoch` advances on every restricted path update and on every
  manual setting save except one clearing a metered mark it already counted,
  including a save undone before the next read. The delivery worker records the
  epoch when it admits a transfer and stops the transfer once the epoch moves.
  It pauses with `local-restricted-mid-transfer` and restarts at once the first
  time, checking the network again before it sends. `Gate.Wait` also returns the
  local `State` now, and `Gate.Check` takes it and pauses the same way.
- **The receiver stops a transfer after its own restriction clears.**
  `State.RestrictedEpoch` now crosses the wire. The delivery worker records the
  peer's epoch from `net.status` when it admits a transfer and sends it with
  every `have`, `batch.begin`, `batch.put`, `batch.commit`, and `apply.v2`
  call. Once the receiver's own epoch has moved, it refuses each of those calls
  with `receiver-restricted-mid-transfer` and writes nothing. The worker pauses
  with `peer-restricted-mid-transfer` and restarts at once the first time.
  A re-probe that reports a moved peer epoch pauses the same way before the
  next call.
  Further consecutive restarts back off from 1 s to 60 s until a batch commits
  or the attempt ends another way.
  `artifact.Refusal` replaces `artifact.LiveRefusal`, and the syncservice
  client's bulk calls take the admitted epoch.
- **syncservice v2 for artifact consumers.** `ChangeEnvelope.Artifacts` names a
  change's roots. `BindDelivery` uses the v2 hash domain for artifact changes.
  The hash includes the root count, then each root's kind followed by its digest
  and size, preserving root order.
  A change without artifacts
  keeps its v1 ID byte for byte. `RegisterArtifactConsumer` serves `export.v2`,
  `apply.v2`, and the store's artifact methods. `apply.v2` passes the roots whose
  closures are complete in the receiver's own store to `ApplyArtifacts` and
  refuses a consumer's
  acknowledgement while any root closure is missing (`ErrIncompleteAck`). `Fence`
  and `Receipt` give consumers replay, stale, and need-snapshot decisions, and
  `ApplyResult` gains `Stale`, `HeldDigest`, and `Partial`. The v1 export and
  apply paths refuse any change that carries artifacts.
- **Delivery v2 and delivery status.** `synckitd serve` runs one worker per
  configured service and peer. Artifact workers coalesce kicks for 10 s from
  the oldest unrun kick; later kicks do not extend that deadline. Workers using v1
  run without that delay. While a peer is offline, a newer export supersedes
  the pending change, so one pending change remains. A kick during an artifact
  transfer causes a new export at the next batch boundary, after at least one
  batch completes. Before transferring artifacts, the worker checks both hosts'
  network state. It then ships only the objects the peer
  lacks and resumes an interrupted batch from the parts the peer already holds.
  The change counts as delivered only after the peer acknowledges it with every
  root complete. Pauses report a reason code such as `local-cellular`, `peer-unreachable`, or
  `peer-incompatible`, and resume when the network changes. Errors back off from
  30 s to 5 min. The new `delivery` package exposes `Status` and `Kick`, served
  by the daemon's `delivery.status` and `delivery.kick` methods. A revision is
  durable on a peer only once `PeerStatus.Acked` reaches it.
- **In-process delivery tests with `daemon.NewHarness`.** `HarnessConfig`
  supplies hosts with separate state directories, local service transports,
  and network monitors. Its `Links` callback supplies peer transports, and
  `ArtifactMaxWait` and `RetryInterval` control test timing. `Harness` runs
  the real delivery workers and v2 state store without SSH or launchd.
  `Kick` queues work, `Status` reports it, and `WaitIdle` waits for a selected
  worker to have no queued kick or running attempt. It returns idle or paused
  status. Failed workers keep retrying while `WaitIdle` waits; its context bounds
  the wait. `Close` stops workers and closes local service transports.
- **`rpc.ErrUnknownMethod` marks a daemon that predates a method.**
  `rpc.ReplyError` turns a failed reply's `Error` into an error. It wraps
  `ErrUnknownMethod` only for the dispatcher's own `unknown method "<name>"`
  reply; any other text, including a handler error that starts with the same
  words, stays an opaque error. The `delivery` and `syncservice` clients, the
  `synckitd consent` commands, and `synckitd reconcile` wrap their reply errors
  this way, so `errors.Is(err, rpc.ErrUnknownMethod)` tells a daemon that needs
  upgrading from a failed handler. Their error text is unchanged.

### Changed

- **Delivery state moves to v2, with no downgrade.** synckitd now keeps
  delivery state in `delivery-v2.json` under the mesh directory, with pending
  change envelopes in `delivery-v2/pending/`. Migration is lazy: a delivery-state
  access that finds `delivery-v2.json` missing reads and migrates
  `delivery-v1.json`, if present. Startup only schedules workers for configured
  pairs of services and peers; an empty set leaves migration for a later access.
  A delivery status request also reads the store and can trigger migration.
  The migration keeps each acknowledged revision, drops
  the v1 pending change, which the next export re-stages, and removes the v1
  file.
  An older synckitd cannot read the v2 state, so do not downgrade after
  upgrading.
- **`synckitd reconcile` runs its pass inside the running daemon.** The CLI no
  longer reconciles consumers or delivers itself. It sends the `reconcile` RPC
  to synckitd, which reconciles every consumer, starts delivery lanes for hosts
  registered since the daemon started, and kicks delivery. The command fails
  when the daemon is not running.

### Fixed

- **`synckitd install` restarts a helper whose program was replaced in place.**
  An upgraded helper keeps its program path, so its LaunchAgent plist used to
  stay byte-identical and launchd kept running the old build. Each agent's
  environment now carries `SYNCKIT_PROGRAM_SHA256`, the digest of its program:
  a changed program changes the plist, so launchd reloads the job, while an
  unchanged program leaves the job running. Install boots a job with a
  changed plist out before it writes the new one. If that boot-out fails,
  the old plist and the old job stay in place; if a later step of the reload
  fails, the new plist is on disk and the old job is already gone. Either way
  the next install finishes the reload, instead of recording the new build
  while the old one keeps running.
- **A failed `rpc.Client.Call` retires its lane under the caller's context.**
  A call that failed because its own deadline or cancellation ended used to
  wait up to 5 s for the daemon to finish the abandoned request before
  returning. Retirement now inherits the caller's context, so it tears down a
  lane with a call still pending once that context ends. Any close that
  reaches daemonkit v0.23.0's graceful go-away can still outlast the caller's
  context, because the go-away runs detached from it, bounded by daemonkit's
  10 s write timeout. That covers a peer rejecting a call while its context is
  still live, and a canceled or expired call whose pending calls had already
  settled when retirement began.

## [0.39.2] - 2026-08-31

### Fixed

- gosec annotations for the v0.39.1 tailscale resolver. The status call carries
  the `G204` waiver its sibling `tailscale cert` call already had, and the new
  test's fixture files are written with tighter modes. v0.39.1 is functionally
  identical; take this one to keep `golangci-lint` green.

## [0.39.1] - 2026-08-31

### Fixed

- **meshtrust finds the tailscale CLI on a Homebrew install.** A daemon's spawn
  environment does not carry the shell's PATH, and the only fallback was
  `/Applications/Tailscale.app/Contents/MacOS/Tailscale`, the path the macOS GUI
  app ships. On a host whose tailscale came from Homebrew that path does not
  exist, so `tailscale status` failed with `no such file or directory`, the
  trust provider failed closed, and every tailnet peer lost its authorization —
  a consuming daemon still served reads to those peers but rejected their
  writes. `tailscaleBinary` now resolves through PATH first, then
  `/Applications/Tailscale.app/Contents/MacOS/Tailscale`,
  `/opt/homebrew/bin/tailscale`, and `/usr/local/bin/tailscale`, and both the
  status call and `tailscale cert` minting share it.

## [0.39.0] - 2026-08-30

### Removed

- **The pre-v0.21 legacy LaunchAgent sweep.** `removeAgent` used to fall back to
  `launchd.RemoveUnmarked` when `launchd.Remove` refused a plist for carrying no
  ownership marker — a one-time waiver for installs written before daemonkit
  v0.21. Every fleet host runs v0.23.0 and an upgrade is delete-and-reinstall
  clean, so no install on disk still has that shape. The waiver, the
  `ErrNotOwned` branch that reached it, and the launchctl test double that
  existed only to exercise it are gone, and `removeMarkedAgent` is plain
  `removeAgent` now that the "Marked" qualifier contrasts with nothing.

  **Cut ahead of the daemonkit release that deletes `launchd.RemoveUnmarked`.**
  synckit v0.38.0 calls that symbol, so a build resolving v0.38.0 against a
  daemonkit that no longer exports it fails to compile. Take v0.39.0 before, or
  together with, that daemonkit release.

### Fixed

- **`ensuredServePlist` built its `LogPath` at the pre-v0.22 `~/<label>/daemon.log`.**
  `launchd.Agent.Plist` validates the field, so it could not simply be dropped
  for going unasserted; it now comes off `paths.Agent(label)`, the same source
  `Ensure` falls back to when `Daemon.Log` is empty, so it cannot go stale again.

## [0.38.0] - 2026-08-26

### Changed

- Requires daemonkit v0.23.0, which moves every daemon's private state from
  `~/<Label>` to `~/.daemonkit/a/<Label>`, inside the hidden directory
  daemonkit already owns. `com.github.yasyf.synckit.serve` no longer cuts a
  directory straight into the user's home.

  There is no migration and no fallback read: the serve agent comes up fresh
  under the new root and `~/com.github.yasyf.synckit.serve` stays where it
  lies. Delete it by hand only after the agent has respawned under the new
  root — an unset `Daemon.Log` defaults into the state directory and is baked
  into launchd's `StandardOutPath`, so a directory removed while the old plist
  is still loaded comes straight back on the next respawn just so launchd can
  open its log. The gate is the plist being re-materialized, not the binary
  being upgraded.

  This release skips daemonkit v0.22.0's `~/.daemonkit/agents/<Label>`
  entirely, so upgrading to it leaves one stale directory rather than two.

## [0.37.2] - 2026-08-16

### Fixed

- The serve LaunchAgent runs `synckitd serve` again. v0.37.0 moved that one
  agent from synckit's own launchd path onto `daemonkit.Daemon` and dropped its
  argument in the move, leaving `ProgramArguments` holding the staged program
  alone. synckitd dispatches on argv, so launchd ran the root command, which
  prints help and exits: the job crash-looped under `KeepAlive`, and
  `synckitd install` blocked on a socket that never appeared, timed out, and
  aborted before converging the reconcile tick or any consumer helper. `install`
  could not succeed on 0.37.0 or 0.37.1. Upgrade, then re-run `synckitd install`.

### Changed

- Build with Go 1.26.6. The `toolchain` directive moves, not the `go` one, so a
  consumer still builds synckit on 1.26.5. It closes the two standard-library
  advisories synckit's own code reaches: GO-2026-6088 in `encoding/xml`, which
  the ioreg plist decoder in `presence` calls, and GO-2026-5972 in
  `encoding/asn1`, which `rpc.ServeSpawned` reaches through daemonkit's handoff.

## [0.37.1] - 2026-08-03

### Fixed

- Release builds drop the Linux targets. daemonkit v0.21 compiles only on
  macOS, so the v0.37.0 release run failed on its `linux_arm64` build before
  publishing anything; v0.37.0 remains a valid module version with no release
  artifacts behind it.

## [0.37.0] - 2026-08-03

### Changed

- Pin daemonkit v0.21.2. Synckit composes the single root `daemonkit` package —
  `Serve`, `Open`, `Ctx`, `Owned`, `Cmd` — instead of the `daemon`, `proc`,
  `worker`, `wire`, and `service` packages v0.20 exposed.
- `helperruntime.Config` is reshaped: `Socket`, `Workers`, `Children`, and
  `StopStore` are gone; `Program daemonkit.Program` and `MaxFrame daemonkit.Bytes`
  are new; `Prepare` takes a `daemonkit.Ctx` in place of a `daemon.Activation`;
  and `App.RuntimeBuild` is deleted. The new `helperruntime.Spec` derives a
  helper's socket, lock, state dir, and launchd job from its label alone, so
  neither end declares a path.
- `hostregistry.NewExecRunner` accepts the new `hostregistry.Commander` interface
  (`Run(context.Context, daemonkit.Cmd) (daemonkit.RunResult, error)`) in place
  of `*worker.Pool`; both `*daemonkit.Owned` and `daemonkit.Ctx` satisfy it. Each
  command now bounds its own run at 12 minutes and its output at 16 MiB.
- `rpc.MaxFrame` is now the frame size that still carries a 16 MiB body after
  base64 expansion and envelope reserve; the body ceiling itself is the new
  `rpc.MaxPayload`.
- Consumer helper LaunchAgents no longer carry `LimitLoadToSessionType` or
  `ProcessType`. A manifest's `helper.session_type` is still accepted and
  validated but no longer reaches the plist — daemonkit v0.21's launchd model has
  no successor field.
- `synckitd install` records the labels it converged in
  `<mesh>/installed-agents.json` and sweeps the ones a later run no longer plans,
  since v0.21's launchd keeps no state of its own. `synckitd uninstall` now also
  deletes the programs it staged under `<mesh>/bin`, and neither verb aborts on a
  single unreadable manifest.
- Adding a peer refuses a non-macOS host by kernel name before any brew command
  runs, instead of misreporting Linuxbrew's refusal as an unpublished formula.
- A manifest that fails to load no longer fails the scan. `manifest.Discover`
  skips it, logs the path and the offending field, and returns every manifest
  that did load alongside a `[]manifest.Skipped` naming the ones it did not, so
  one consumer's stale file cannot stop the rest of the mesh from converging —
  and `synckitd install` leaves a skipped consumer's agents in place, sweeping
  only agents whose manifest is absent rather than unloadable. `synckitd status`
  lists each
  skipped consumer with the reason. An unreadable manifests directory, and two
  files claiming the same service, stay fatal.

### Removed

- `rpc.SpawnedClient` and `rpc.NewSpawnedClient`. A spawned service is served over
  daemonkit's handoff socketpair; `rpc.Contract` and `rpc.SpawnLimits` state the
  session both ends adopt.
- The `synckit.rpc.runtime.health` operation, with `rpc.RuntimeHealth`,
  `rpc.EncodeRuntimeHealth`, and `rpc.RuntimeHealthOp`. Process liveness is
  daemonkit's to report.
- `manifest.ServiceSpec.Socket`. A resident service derives its socket from the
  helper's launchd label. The manifest decoder rejects unknown fields, so every
  manifest still carrying a `service.socket` key fails to load and must be
  regenerated — re-run each tool's own install command after upgrading.

### Migration

- **Every consumer must re-register its manifest.** `manifest.ServiceSpec`
  rejects unknown fields, and this release deletes `service.socket`, so a
  manifest written by an older synckit no longer loads. Nothing breaks while you
  get to it: the skipped consumer's helper keeps running under the registration
  it already has, `synckitd install` leaves its agents alone, and every other
  consumer converges normally. What the consumer does not get is new
  configuration, because synckit can no longer read what it asked for. Re-run
  each tool's own install command (`reposync install`, `cookiesync install`,
  `cc-pool install`, …), then `synckitd install`. `synckitd status` lists what
  loaded and what was skipped, with the offending field for each.
- The wire build is now
  `com.yasyf.synckit.rpc/4d9aa242cd68e09b6516b1f31361cc9f2496e5ac1028a9910788fe90773578e2/v1`
  (was `.../80574f71afde89fd7be498f813094104a6042dc04fd35bf8e2320de41ebac71c/v1`),
  because the runtime-health operation left the schema. A v0.36 peer is refused at
  handshake, so every node in a mesh upgrades together.

## [0.36.4] - 2026-07-27

### Fixed

- Pin daemonkit v0.20.9 so every user-home-derived durable path — the launchd
  plist directory, the stable program root, the artifact store — resolves the
  invoking user's home through the passwd database instead of `$HOME`. A
  consumer helper installed from a Homebrew postinstall no longer renders its
  plist and stages its binary under the sandboxed temp `HOME` that launchd
  refuses to bootstrap from.
- `launchctl` exit 5 is no longer waited out as a transient in-flux state, so a
  permanent launchd denial surfaces as a diagnostic naming the bootstrapped
  plist path instead of six silent retries.
- Controller startup recovery reconciles in a recovery mode: a persisted desired
  agent whose install fails is logged and left as drift for a later converge
  rather than failing recovery closed, so a wedged `synckitd` agent can no
  longer block the reconcile that would repair it.

## [0.36.3] - 2026-07-26

### Fixed

- Consumer helper LaunchAgents no longer carry `LimitLoadToSessionType` or
  `ProcessType`. The session limit made `launchctl bootstrap` refuse with
  `Input/output error` when a helper was installed over ssh, and `ProcessType`
  `Background` starved helper subprocesses past their deadlines under load; a
  manifest's `helper.session_type` is still validated but materializes no
  launchd key.
- Plain-executable helper programs register at daemonkit's digest-keyed stable
  path (`StableProgramFrom`, daemonkit v0.20.8) instead of the versioned
  Caskroom target their alias resolved to, so a consumer cask upgrade no longer
  strands the plist on a path that no longer exists. Helpers whose executable
  lives inside a `.app` bundle keep resolving as before.

## [0.36.2] - 2026-07-25

### Fixed

- Pin daemonkit v0.20.6 so a `synckitd` launchd agent whose service was booted
  out reads as drift instead of a hard failure (`launchctl print` exit 113 on
  current macOS), unwedging the cold Homebrew-upgrade path on hosts running a
  stale build.
- Durable untrack now runs off the child settlement path, so a slow record
  store can no longer terminalize a `synckitd` worker claim, and worker
  children inherit the daemon's `PATH`.

## [0.36.1] - 2026-07-24

### Changed

- `synckitd` launchd agents register at daemonkit's version-stable program
  path (`~/.daemonkit/bin/synckitd`); daemonkit v0.20.1 heals stored
  registrations stranded by Homebrew upgrades.

## [0.35.2] - 2026-07-24

### Fixed
- Pin daemonkit v0.19.1 so a terminalized runtime worker claim tears down the
  resident daemon and listener instead of leaving a process that cannot admit
  work.
- Releases now require an annotated tag signed by the fleet release key before
  any artifact is built or published.

## [0.35.0] - 2026-07-24

### Changed
- Pin daemonkit v0.18.0: the verifier worker lane sizes itself from
  `trust.VerifierWorkerBudgets()`, and `synckitd` dispatches
  `trust.RunVerifierChild` at the top of `Execute` so the serve-time trust
  self-probe passes and signed-role peers verify.

## [0.34.0] - 2026-07-24

### Changed
- Pin daemonkit v0.17.4 so helper runtime drain settles admitted requests and
  terminal transport acknowledgements before socket teardown.

## [0.33.0] - 2026-07-24

### Added
- Exact schema-v1 `rpc-serve-v1` remote sessions with a 32-byte random nonce
  echo before daemonkit framing.
- Immutable registered SSH host facts containing explicit user, HostKeyAlias,
  ordered dial addresses, and an absolute remote `synckitd` path.
- `helperruntime.New` composes resident helpers from exact daemonkit worker and
  child owners plus one product preparation/publication callback.
- Durable full/delta revision delivery with base fencing, idempotent receipts,
  and no-change suppression.

### Changed
- Pin daemonkit v0.17.2 and resolve each RPC dispatcher from the exact
  publication already admitted for its wire request. `helperruntime.Config`
  accepts the dispatcher directly so consumers cannot bypass that resolution.
- The Synckit-owned RPC suite now derives one exact
  `com.yasyf.synckit.rpc/<schema-sha256>/v1` wire build from its canonical schema.
  Daemonkit rejects every other schema before dispatch.
- Local spawned services use daemonkit's sealed spawned-session endpoint and a
  fixed `rpc-serve-v1 <service-id>` command.
- Remote services use absolute `/usr/bin/ssh`, `-F /dev/null`, one mode-0600
  known_hosts file, explicit user and HostKeyAlias, and no PTY, X11, agent,
  proxy, or forwarding surface.
- `synckitd serve` now uses daemonkit's publication runtime and unified worker
  and child ownership. LaunchAgent replacement is owned by service convergence.

### Removed
- Arbitrary `TransportRunner`, `Stdio`, `SSHStdio`, and command-transport APIs.
- Product stop-control roles for unsigned `synckitd`; no TeamID or signing
  identity is invented for local or remote service authentication.
- The EOF-delimited `rpc-once/GetState` protocol and schema.

## [0.30.0] - 2026-07-23

### Added
- `helperruntime.New` composes an embedded consumer helper from product-owned
  workers, state, resources, activation, and drain hooks while Synckit privately
  owns exact wire identity, runtime health, admission, stop authority, and the
  shared service-process store.
- `hostregistry.WithExecRunner` and `syncservice.WithTransportRunner` provide
  callback-scoped, crash-recoverable process ownership for concurrent CLI
  commands and local/SSH sync transports. Escaped runners and transports fail
  deterministically after the scope settles.

### Changed
- Pin daemonkit v0.10.0 as the exact runtime dependency for the fleet hard cut.
- The Synckit-owned RPC suite now derives one exact
  `com.yasyf.synckit.rpc/<schema-sha256>/v1` wire build from its canonical schema.
  Daemonkit rejects every other schema before dispatch.
- `rpc.Server.ServeSession` now serves one spawned-parent stdio session through
  daemonkit's exact framed engine without a synthetic listener or local adapter.
- `synckitd serve` now uses daemonkit's sole composed wire runtime, product runtime-health
  observation, receipt-authenticated stop control, exact release identity, readiness, and drain.
- LaunchAgent installation now stops and settles the exact incumbent generation before
  converging the durable desired set through daemonkit's service controller.

### Removed
- Public `syncservice.Stdio` and `syncservice.SSHStdio` constructors that exposed
  a caller-owned `*supervise.Pool`; process-backed transports now require the
  opaque scoped runner.
- The duplicate `service` package, arbitrary plist keys, manual launchctl retry
  machinery, and the unused manifest `launchd`/helper-label fields.

## [0.23.0] - 2026-07-20

### Added
- `meshtrust`: `Provider.SelfHostLabel` exposes this machine's bare MagicDNS label
  (the name's first label), for composing plaintext-http tailnet URLs — a bare
  label escapes the `ts.net` HSTS preload, so browsers don't force it to https.
  The label joins the `TrustedOrigin` set: skipped when empty (a degenerate
  leading-dot name must not admit the empty origin), and quarantined on name
  collision like the full name.

## [0.22.0] - 2026-07-20

### Added
- `meshtrust`: `MintCert` mints a TLS certificate for a MagicDNS name into a caller
  directory by shelling out to `tailscale cert` (same CLI channel and macOS app-bundle
  fallback as the status source). The host is validated post-normalization (DNS shape
  only — no flags, no path separators) and the minted files are stat-checked before
  success, so a flag-swallowed positional can never return silently empty-handed.
- `meshtrust`: the status snapshot now parses top-level `CertDomains`;
  `Provider.SelfCertDomain` exposes the normalized first entry (empty when the
  tailnet's HTTPS-certificates feature is off), and a non-empty cert domain joins the
  `TrustedOrigin` set — quarantined on name collision like `SelfDNSName`.

## [0.21.0] - 2026-07-19

### Added
- `meshtrust`: `Provider.SelfDNSName` exposes this machine's normalized MagicDNS
  name (lowercase, no trailing dot; empty while tailscale is down), for composing
  user-facing tailnet URLs. A DNS-name collision quarantines the name here too,
  matching the fail-closed `TrustedOrigin` set.

## [0.20.0] - 2026-07-19

### Changed
- The RPC transport now runs on daemonkit sub-primitives (sessions, dispatch), replacing
  synckit's bespoke unix-socket plumbing.

### Fixed
- The resident `synckitd serve` daemon and consumer helper agents no longer set launchd
  `ProcessType` to `Background`. Under sustained host load, the `darwinbg` clamp starved their
  `ioreg` and `git` probe subprocesses past bounded deadlines, killing interactive auth primes
  with `run ioreg: signal: killed`; the periodic reconcile tick remains `Background`.
- `authkit` helper discovery honors an explicit `HOMEBREW_PREFIX` exclusively instead of
  falling through to the `/opt/homebrew` and `/usr/local` defaults behind it — the fallback
  scan resolved bundles the caller's Homebrew does not own and broke temp-prefix test
  isolation on hosts with authkit installed.

## [0.17.0] - 2026-07-17

### Added
- `meshtrust/` package, extracted from cc-present's `internal/trust` + tailnet listener
  factory: a fail-closed network-trust `Provider` over the shared host mesh
  (`hostregistry.Mesh`) joined with live `tailscale status` addresses. `TrustedPeer` /
  `TrustedOrigin` match cc-interact's `daemon.Config` hook shapes (no cc-interact import),
  `SelfAddrs`/`Mesh` expose the resolved set, and `Listeners` prebinds one extra HTTP
  listener per tailnet address (port-hint first, then ephemeral; unspecified addresses
  refused) for a loopback-bound daemon. Snapshots cache for 30s with a single-flight
  refresh; an unreadable registry, a registry naming no self identity, a non-`Running`
  tailscale backend, or any unparseable address trusts nothing, and a refresh under a
  canceled caller context is never cached.

## [0.16.0] - 2026-07-16

### Added
- `consent/` and `authkit/` packages: a domain-agnostic consent engine plus a client for
  the signed authkit helper, generalized from cookiesync's `internal/auth` so cc-sudo and
  cookiesync share one implementation. The engine decides a local prompt versus a routed
  peer approval and enforces the fail-closed routed handshake (a fresh nonce per attempt,
  exact nonce+endpoint echo or terminal failure, a binding mismatch is fatal — never a
  retry). It carries an optional attestation extension (`argv`/`nonce`/`signed_by`) that
  binds a Secure Enclave signature over `nonce ‖ sha256(canonical(argv) ‖ 0x00 ‖ origin_host)`;
  synckitd forwards it opaquely and never verifies it. The `authkit` client maps the helper's
  exit codes, including the new `4` (caller-rejected/usage error — a hard failure, never
  degraded or routed around).
- `synckitd consent request|relay|presence` exposes the engine over the daemon socket; the
  requestor is derived server-side from the peer's socket identity, never client-supplied.

### Removed
- The pre-cutover legacy-mesh migration and per-tool LaunchAgent bootout. `synckitd` no
  longer seeds its shared host mesh from the retired per-tool `reposync`/`cookiesync`
  registries (`hostregistry.MigrateLegacyMesh` is deleted, along with the `serve`/`reconcile`
  calls to it), and `synckitd install` no longer boots out the retired
  `com.github.yasyf.{reposync,cookiesync}.{reconcile,watch}` agents. Both were one-time
  cutover aids from before the single shared daemon; every host has long since converged onto
  the shared mesh.

### Fixed
- `install` no longer fails with launchd's EIO (`Bootstrap failed: 5: Input/output error`) when it
  reloads a running KeepAlive agent. Booting out a live KeepAlive job is asynchronous — the old
  registration can still be draining, or KeepAlive can have respawned the job — so the immediate
  bootstrap raced launchd's catch-all EIO; install now retries the bootout-then-bootstrap pair on
  exit 5 with a doubling backoff. A persistent EIO on a session-limited agent
  (`LimitLoadToSessionType`) now names the likely cause — installing from outside that session type,
  e.g. over ssh — instead of surfacing the bare exit code.
- The shared TUI no longer renders past the bottom of the terminal. The master-detail split
  double-subtracted each panel's horizontal padding, so a row sized to the full column width wrapped
  onto a second line and pushed the layout off-screen; both panes now render at their budgeted width
  without wrapping, and each fills its full column instead of coming up two cells short.
- The router's help bar now reserves its true height. Expanded help (`?`) prints one line per binding
  and a tab switch can change how many bindings show, but the router reserved a fixed single row and
  let the overflow shove the view past the last terminal line; it now measures the help height live
  and reflows the active screen whenever help toggles or the active tab changes.
- The Hosts tab's removal confirmation no longer pushes the list past the terminal. The confirm box
  stacked three rows below a body that already filled the height budget; opening or closing the
  prompt now recomputes the split so its box is reserved out of the list instead of overflowing.

### Added
- Busy-awareness through the watch layer. `watch.Gate` (with `watch.WithGate`) teaches the engine
  to defer a busy item's evaluation instead of acting on it: nothing is recorded or notified while
  the item is busy, the evaluation retries at a configurable cadence, and an item deferred past a
  max-defer window fires through — so a pending change lands right after the item goes idle
  instead of parking until an external tick. An ungated engine behaves exactly as before.
- Busy on the wire: `syncservice.WatchItem` gains `busy`/`busy_reason`, and `SyncResult`/
  `ReconcileResult` gain `skipped_busy`. `SyncConsumer` is unchanged.
- The daemon gates each manifest's watch engine on the busy state its consumer reports via
  `List`, retrying at the manifest's debounce cadence and firing through after ten windows. The
  gate shares its `List` round trip with the fingerprint resolver, so a gated evaluation costs
  one RPC, not two.
- The daemon's watch-notify path now runs a per-peer circuit breaker. The first failed notify to
  a peer logs once, captures a one-line tailscale snapshot of that peer (online, direct or DERP,
  endpoint), and opens the breaker; further notifies are suppressed while a retry probes on a
  doubling cooldown (30s up to 5m). A successful retry is a full-manifest sync, so recovery,
  catch-up, and the single 'recovered after <duration>' line are one act.

### Changed
- `converge.Reconcile` takes a `*converge.PeerStatus` and logs unreachable peers per outage
  instead of per pass: one line when a peer goes down, one with the outage duration when it
  recovers. Skip semantics are unchanged. Consumers hold one tracker for the life of their
  process.
- hostregistry: pin ssh targets to tailscale MagicDNS FQDNs — DetectSelf and tailscale discovery
  now mint `user@host.<tailnet>.ts.net` targets (previously the bare first label), so peer ssh
  always rides the tailscale path instead of racing LAN DNS. Discovery and the hosts TUI
  match/display peers by short node label via the new `hostregistry.HostNode`. Existing
  short-name registrations keep working; `host rm` + `host add` each peer to adopt FQDN dialing.

## [0.4.2] - 2026-06-27

### Fixed
- The shared TUI's Hosts tab no longer blanks to a full "Discovering hosts…" screen on every launch.
  It seeds the known (registered) mesh hosts instantly and revalidates in place — discovered hosts
  and verify results update as the background scan finishes, with a subtle "refreshing…" indicator.

## [0.4.1] - 2026-06-27

### Fixed
- The shared TUI's Hosts tab now sorts registered mesh peers above merely-discovered candidates,
  instead of interleaving them.

## [0.4.0] - 2026-06-27

### Added
- `tui` package: the shared terminal-UI shell (tab router, master-detail, filter bar, theme) and
  the Hosts tab, extracted from reposync so every consumer drives the same UI. `tui.Run(ctx,
  Options{Brand, Screens, Runner})` builds the app from consumer content screens and always
  appends the shared Hosts tab; consumer screens implement the exported `Screen` interface and
  compose the exported primitives (`MasterDetail`, `SplitDims`, `FilterBar`, the style vars).
- `hostregistry.Config.Binary` (and `MeshBinary`): the binary name probed over ssh to decide a
  host is bootstrapped, split from `Config.Name` (the `~/.config/<Name>` config-dir name).

### Fixed
- Host discovery no longer lists the local Mac in its own Hosts list. Bonjour advertised self
  under its `.local` name, which slipped past the tailscale self-skip; `discoverBonjour` now drops
  the candidate whose node matches `scutil --get LocalHostName`.
- A peer that has the daemon installed now reads "installed" instead of "reachable, not installed".
  `Verify`/`RemoteInstalled` for the shared mesh probe `synckitd` (via `Config.Binary`) rather than
  the mesh's config-dir name `synckit`, which was never an installed binary.

## [0.3.0] - 2026-06-26

### Changed
- Replace the stringly-typed CLI action contract between synckitd and its consumers with a
  typed RPC service. The new `syncservice` package defines a `SyncConsumer` interface
  (capabilities/list/reconcile/sync/get_state) served over the existing newline-JSON `rpc`
  as `svc.`-namespaced methods, a typed `Client` over socket/stdio/ssh-stdio transports, and
  an explicit capabilities surface. The registry payload stays an opaque `json.RawMessage`
  so its int64 CRDT stamps round-trip byte-exact. The manifest's `actions{}`
  + `watch.list_cmd` are replaced by a `service{transport,serve_args,sock}` block; the daemon
  drives consumers over the typed client (with async, retrying engine startup) instead of
  rendering and shelling argv templates.

### Added
- `rpc.ServeConn` (a streaming request/response loop over one stdio/ssh pipe), `rpc.CallRaw`
  and `rpc.Proxy` (raw byte-exact forwarding for a consumer's `rpc-serve` bridge), the
  exported `rpc.ReadLine`, and `hostregistry.SSHArgv`.

### Removed
- The action-template machinery (`manifest.ActionSpec`/`ActionVars`/`Render`),
  `manifest.WatchItem` (moved to `syncservice`), and the unused `converge/cliconverge` package.

## [0.2.0] - 2026-06-25

### Added
- `synckitd`, the generic per-machine sync daemon (`cmd/synckitd` + `daemon/`): one shared
  host mesh, rpc socket, reconcile tick, and watch supervisor that drive consumers through
  declarative JSON manifests and a CLI action contract (`list`/`reconcile`/`sync`/`state
  get-json`/`state apply-json`), shelling out to each consumer binary.
- `hostregistry.Mesh` (the single shared `~/.config/synckit` mesh), `MigrateLegacyMesh`, and
  `VerifyBinary`.
- `manifest`, `converge/cliconverge`, and `watchbackend` packages; optional
  `service.AgentSpec.Binary` for per-consumer helper agents.
- goreleaser release of the `synckitd` binary to the Homebrew tap (`brew install
  yasyf/tap/synckitd`).

[Unreleased]: https://github.com/yasyf/synckit/compare/v0.51.0...HEAD
[0.51.0]: https://github.com/yasyf/synckit/compare/v0.50.0...v0.51.0
[0.50.0]: https://github.com/yasyf/synckit/compare/v0.49.0...v0.50.0
[0.49.0]: https://github.com/yasyf/synckit/compare/v0.48.0...v0.49.0
[0.48.0]: https://github.com/yasyf/synckit/compare/v0.47.0...v0.48.0
[0.47.0]: https://github.com/yasyf/synckit/compare/v0.46.0...v0.47.0
[0.45.0]: https://github.com/yasyf/synckit/compare/v0.44.0...v0.45.0
[0.44.0]: https://github.com/yasyf/synckit/compare/v0.43.0...v0.44.0
[0.43.0]: https://github.com/yasyf/synckit/compare/v0.42.0...v0.43.0
[0.42.0]: https://github.com/yasyf/synckit/compare/v0.41.2...v0.42.0
[0.41.2]: https://github.com/yasyf/synckit/compare/v0.41.1...v0.41.2
[0.41.1]: https://github.com/yasyf/synckit/compare/v0.41.0...v0.41.1
[0.41.0]: https://github.com/yasyf/synckit/compare/v0.40.0...v0.41.0
[0.40.0]: https://github.com/yasyf/synckit/compare/v0.39.2...v0.40.0
[0.39.2]: https://github.com/yasyf/synckit/compare/v0.39.1...v0.39.2
[0.39.1]: https://github.com/yasyf/synckit/compare/v0.39.0...v0.39.1
[0.39.0]: https://github.com/yasyf/synckit/compare/v0.38.0...v0.39.0
[0.38.0]: https://github.com/yasyf/synckit/compare/v0.37.2...v0.38.0
[0.37.2]: https://github.com/yasyf/synckit/compare/v0.37.1...v0.37.2
[0.37.1]: https://github.com/yasyf/synckit/compare/v0.37.0...v0.37.1
[0.37.0]: https://github.com/yasyf/synckit/compare/v0.36.4...v0.37.0
[0.36.4]: https://github.com/yasyf/synckit/compare/v0.36.3...v0.36.4
[0.36.3]: https://github.com/yasyf/synckit/compare/v0.36.2...v0.36.3
[0.36.2]: https://github.com/yasyf/synckit/compare/v0.36.1...v0.36.2
[0.36.1]: https://github.com/yasyf/synckit/compare/v0.35.2...v0.36.1
[0.35.2]: https://github.com/yasyf/synckit/releases/tag/v0.35.2
[0.35.1]: https://github.com/yasyf/synckit/releases/tag/v0.35.1
[0.35.0]: https://github.com/yasyf/synckit/releases/tag/v0.35.0
[0.34.0]: https://github.com/yasyf/synckit/releases/tag/v0.34.0
[0.33.0]: https://github.com/yasyf/synckit/releases/tag/v0.33.0
[0.30.0]: https://github.com/yasyf/synckit/releases/tag/v0.30.0
[0.23.0]: https://github.com/yasyf/synckit/releases/tag/v0.23.0
[0.22.0]: https://github.com/yasyf/synckit/releases/tag/v0.22.0
[0.21.0]: https://github.com/yasyf/synckit/releases/tag/v0.21.0
[0.20.0]: https://github.com/yasyf/synckit/releases/tag/v0.20.0
[0.19.1]: https://github.com/yasyf/synckit/releases/tag/v0.19.1
[0.17.0]: https://github.com/yasyf/synckit/releases/tag/v0.17.0
[0.16.0]: https://github.com/yasyf/synckit/releases/tag/v0.16.0
[0.4.2]: https://github.com/yasyf/synckit/releases/tag/v0.4.2
[0.4.1]: https://github.com/yasyf/synckit/releases/tag/v0.4.1
[0.4.0]: https://github.com/yasyf/synckit/releases/tag/v0.4.0
[0.3.0]: https://github.com/yasyf/synckit/releases/tag/v0.3.0
[0.2.0]: https://github.com/yasyf/synckit/releases/tag/v0.2.0
