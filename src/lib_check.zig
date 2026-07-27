//! Compile-only reachability check: every decl sox consumes from the `zmx`
//! module must be analysable with neither `ghostty-vt` nor `build_options`
//! wired in. This is a compile-time assertion, not a test — a `test` target
//! cannot express it, because referencing `util` in a test build also pulls
//! in `util.zig`'s own ghostty-coupled test blocks.
const lib = @import("lib.zig");

comptime {
    _ = lib.Cfg;
    _ = lib.Daemon;
    _ = lib.Client;
    _ = &lib.Daemon.ensureSession;
    _ = &lib.ignoreSigpipe;
    _ = lib.DaemonLoopFn;
    _ = lib.LogReInitFn;
    _ = lib.socket;
    _ = lib.ipc;
    _ = &lib.util.findTaskExitMarker;
    _ = &lib.util.respondToDeviceAttributes;

    // U3's sox-original surface. Without these the oracle silently stops
    // covering the newest exports — the same vacuous-oracle failure this
    // campaign has already shipped three times.
    _ = lib.SessionEntry;
    _ = lib.watch;
    // Named explicitly: `_ = lib.watch` only references the module, and Zig
    // does not analyse a module's decls just because the module is mentioned.
    // sox frames its local hub connections with this exact value.
    _ = lib.watch.watch_tag;
    _ = lib.ChildReapedFn;
    _ = lib.AttachExistingError;
    _ = lib.SessionSocketEntry;
    _ = &lib.listSessionSockets;
    _ = &lib.attachExisting;
    _ = &lib.attachExistingInteractive;
    _ = &lib.resizePty;
    _ = &lib.setupSigtermHandler;
    _ = &lib.checkSigterm;

    // U4's deadline-bounded no-reap surface. Without these the oracle
    // silently stops covering the newest exports.
    _ = lib.ipc.DeadlineProbeError;
    _ = &lib.ipc.probeSessionWithin;
    _ = &lib.ipc.killSessionWithin;
    _ = &lib.killSessionNoReapWithin;
}
