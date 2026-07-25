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
}
