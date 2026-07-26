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
// WARNING — this one is actually reachable, unlike its SIGTERM sibling.
// `clientLoop` installs a self-pipe wake handler for SIG.WINCH
// (`installWakeHandler`, main.zig:2787), and every interactive attach reaches
// `clientLoop` through `attachInteractiveClient` — including the embedder's
// `attachExistingInteractive`. `sigaction` is last-writer-wins, so an embedder
// that calls this and then attaches has its flag handler silently replaced.
// Deliberately not re-exported from lib.zig for that reason; no sox call site
// consumes it.
pub fn setupSigwinchHandler() void {
    const act: posix.Sigaction = .{
        .handler = .{ .sigaction = handleSigwinch },
        .mask = posix.sigemptyset(),
        .flags = posix.SA.SIGINFO,
    };
    posix.sigaction(posix.SIG.WINCH, &act, null);
}

// Upstream installs a SIG.TERM wake handler at `daemonLoop` (main.zig:2967).
// That is not reachable here: an embedder supplies its own loop through
// `DaemonLoopFn`, so upstream's `daemonLoop` never runs in its process and
// this flag handler is the only SIG.TERM disposition. The callback seam is
// what makes that true — if an embedder ever runs upstream's daemon loop
// directly, this handler loses the race and its SIGTERM is never observed.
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
        // A refusal is the positive death proof, and it is the whole reason
        // this entry point exists — collapsing it into SessionTransport makes
        // the declared SessionRefused unreachable and silently strands the
        // embedder's proof path on a generic transport failure.
        error.ConnectionRefused => error.SessionRefused,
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

test "attachExisting maps a refused socket to SessionRefused" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const socket_dir = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(socket_dir);
    const socket_path = try socket.getSocketPath(alloc, socket_dir, "refused");
    defer alloc.free(socket_path);

    // Bind+listen, then drop the listener while leaving the socket file in
    // place. That is precisely the shape of a dead backing — the path still
    // resolves, so it is not "absent", but every connect is refused. Telling
    // those two apart is the entire contract of this entry point.
    const fd = try socket.createSocket(socket_path);
    lib_posix.close(fd);

    try std.testing.expectError(error.SessionRefused, attachExisting(socket_path));
}

test "checkSigterm swap clears flag" {
    // Ensure a clean slate from any previous signal state.
    _ = sigterm_received.swap(false, .acq_rel);

    // Tests share one process, so leaving this handler installed would let a
    // later test's SIGTERM set our flag (or lose its own default disposition).
    var prev: posix.Sigaction = undefined;
    posix.sigaction(posix.SIG.TERM, null, &prev);
    defer posix.sigaction(posix.SIG.TERM, &prev, null);

    setupSigtermHandler();
    try posix.kill(lib_posix.getpid(), posix.SIG.TERM);

    try std.testing.expect(checkSigterm());
    try std.testing.expect(!checkSigterm());
}
