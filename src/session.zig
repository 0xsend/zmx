//! Sox-original session surface.
//!
//! This module restores the behaviour sox needs that upstream zmx has no
//! analogue for: attaching to an already-existing backing socket without
//! lifecycle actions, resizing a PTY without terminal-state tracking, and
//! shared-atomic signal flags for SIGTERM/SIGWINCH.
//!
//! It is deliberately narrower than the historical fork's session.zig: it does
//! not re-home upstream's Cfg, Client, Daemon, attach, run, or ensureSession,
//! which all live in upstream's main.zig and stay there.

const std = @import("std");
const posix = std.posix;
const lib_posix = @import("posix.zig");
const cross = @import("cross.zig");
const ipc = @import("ipc.zig");
const socket = @import("socket.zig");
const main = @import("main.zig");

// ---------------------------------------------------------------------------
// Signal handling
// ---------------------------------------------------------------------------

var sigwinch_received: std.atomic.Value(bool) = std.atomic.Value(bool).init(false);
var sigterm_received: std.atomic.Value(bool) = std.atomic.Value(bool).init(false);

fn handleSigwinch(_: posix.SIG, _: *const posix.siginfo_t, _: ?*anyopaque) callconv(.c) void {
    sigwinch_received.store(true, .release);
}

fn handleSigterm(_: posix.SIG, _: *const posix.siginfo_t, _: ?*anyopaque) callconv(.c) void {
    sigterm_received.store(true, .release);
}

// Note: Zig's std.posix.poll() retries on EINTR internally, so SIGWINCH
// alone won't wake a poll call. Resize is deferred until the next I/O event.
//
// WARNING: upstream's CLI `attach` installs a self-pipe wake handler for
// SIG.WINCH via `installWakeHandler` (main.zig). `sigaction` is last-writer-
// wins, so the atomic-flag handler below must never be installed in the same
// process as upstream's wake-pipe handler.
pub fn setupSigwinchHandler() void {
    const act: posix.Sigaction = .{
        .handler = .{ .sigaction = handleSigwinch },
        .mask = posix.sigemptyset(),
        .flags = posix.SA.SIGINFO,
    };
    posix.sigaction(posix.SIG.WINCH, &act, null);
}

// WARNING: upstream's daemon loop installs a self-pipe wake handler for
// SIG.TERM via `installWakeHandler` (main.zig). Embedders that provide their
// own daemon loop (via `DaemonLoopFn`) do not run upstream's loop, so the
// two handlers are not installed together on the library-embedding path.
pub fn setupSigtermHandler() void {
    const act: posix.Sigaction = .{
        .handler = .{ .sigaction = handleSigterm },
        .mask = posix.sigemptyset(),
        .flags = posix.SA.SIGINFO,
    };
    posix.sigaction(posix.SIG.TERM, &act, null);
}

/// Check and clear the SIGTERM flag. Returns true if SIGTERM was received.
pub fn checkSigterm() bool {
    return sigterm_received.swap(false, .acq_rel);
}

/// Check and clear the SIGWINCH flag. Returns true if SIGWINCH was received.
pub fn checkSigwinch() bool {
    return sigwinch_received.swap(false, .acq_rel);
}

// ---------------------------------------------------------------------------
// Attach to an already-existing backing
// ---------------------------------------------------------------------------

pub const AttachExistingError = error{
    SessionAbsent,
    SessionRefused,
    SessionTransport,
};

/// Open an already-existing session socket without taking any of the normal
/// attach path's lifecycle actions. In particular this does not call
/// `ensureSession`, create a socket, or clean up a refused socket. Sox owns
/// the resulting liveness proof and must retain a refusal until it has made a
/// durable roster decision.
pub fn attachExisting(socket_path: []const u8) AttachExistingError!i32 {
    return socket.sessionConnect(socket_path) catch |err| switch (err) {
        error.FileNotFound => error.SessionAbsent,
        else => error.SessionTransport,
    };
}

/// Attach an already-existing backing without lifecycle authority. This never
/// ensures, creates, unlinks, replaces, or rotates the socket; it preserves
/// absent, refused, and transport outcomes for Sox's roster decision.
pub fn attachExistingInteractive(daemon: *main.Daemon) !void {
    const sesh = socket.getSeshNameFromEnv();
    if (sesh.len > 0) {
        return error.CannotAttachToSessionInSession;
    }

    const client_sock = try attachExisting(daemon.socket_path);
    return main.attachInteractiveClient(daemon, client_sock);
}

// ---------------------------------------------------------------------------
// Utility: PTY resize without terminal state tracking
// ---------------------------------------------------------------------------

/// Resize the PTY window size. This is the low-level ioctl call without
/// ghostty-vt terminal state tracking — suitable for daemon loops that
/// don't need terminal serialization.
pub fn resizePty(pty_fd: i32, resize: ipc.Resize) void {
    var ws: cross.c.struct_winsize = .{
        .ws_row = resize.rows,
        .ws_col = resize.cols,
        .ws_xpixel = 0,
        .ws_ypixel = 0,
    };
    const rc = cross.c.ioctl(pty_fd, cross.c.TIOCSWINSZ, &ws);
    std.log.info("resizePty pty_fd={d} cols={d} rows={d} ioctl_rc={d}", .{ pty_fd, resize.cols, resize.rows, rc });
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test "attachExisting maps absent socket to SessionAbsent" {
    const bogus_path = "/tmp/zmx-session-absent-test-nonexistent";
    const result = attachExisting(bogus_path);
    try std.testing.expectError(error.SessionAbsent, result);
}

test "checkSigterm swap clears flag" {
    // Ensure a clean slate from any previous signal state.
    _ = sigterm_received.swap(false, .acq_rel);

    setupSigtermHandler();
    try posix.kill(lib_posix.getpid(), posix.SIG.TERM);

    try std.testing.expect(checkSigterm());
    try std.testing.expect(!checkSigterm());
}
