const std = @import("std");
const main = @import("main.zig");
const socket_mod = @import("socket.zig");
const ipc_mod = @import("ipc.zig");
const util_mod = @import("util.zig");
const lib_posix = @import("posix.zig");

pub const Cfg = main.Cfg;
pub const Daemon = main.Daemon;
pub const Client = main.Client;
pub const ignoreSigpipe = main.ignoreSigpipe;

pub const DaemonLoopFn = main.DaemonLoopFn;
pub const LogReInitFn = main.LogReInitFn;
pub const ChildReapedFn = main.ChildReapedFn;

pub const socket = socket_mod;
pub const ipc = ipc_mod;
pub const util = util_mod;
pub const session = @import("session.zig");
pub const watch = @import("watch.zig");

// Re-export key types at top level for convenience
pub const SessionEntry = util_mod.SessionEntry;

pub const AttachExistingError = session.AttachExistingError;
pub const attachExisting = session.attachExisting;
pub const attachExistingInteractive = session.attachExistingInteractive;
pub const resizePty = session.resizePty;
pub const setupSigtermHandler = session.setupSigtermHandler;
pub const checkSigterm = session.checkSigterm;
// setupSigwinchHandler / checkSigwinch are deliberately NOT re-exported. No sox
// call site consumes them, and the SIGWINCH flag handler is silently replaced
// by `clientLoop`'s wake handler on any interactive attach — so exporting it
// would publish a trap. Reachable as `zmx.session.*` if ever genuinely needed.

/// A backing socket discovered without connecting to it. Sox uses this view
/// while deciding whether an existing roster row is still live: connecting
/// during enumeration can consume a refused socket, which is evidence needed
/// by the subsequent proof transition.
pub const SessionSocketEntry = struct {
    name: []const u8,

    pub fn deinit(self: SessionSocketEntry, alloc: std.mem.Allocator) void {
        alloc.free(self.name);
    }

    pub fn lessThan(_: void, a: SessionSocketEntry, b: SessionSocketEntry) bool {
        return std.mem.order(u8, a.name, b.name) == .lt;
    }
};

/// Kill a backing by name under one deadline without reaping the socket.
/// Confirmation and roster mutation remain the caller's responsibility.
pub fn killSessionNoReapWithin(
    alloc: std.mem.Allocator,
    io: std.Io,
    socket_dir: []const u8,
    name: []const u8,
    timeout_ms: u32,
) ipc.DeadlineProbeError!void {
    const socket_path = socket_mod.getSocketPath(alloc, socket_dir, name) catch return error.Transport;
    defer alloc.free(socket_path);
    return ipc.killSessionWithin(alloc, io, socket_path, timeout_ms);
}

/// Enumerate only direct Unix-domain socket entries in `socket_dir` without
/// connecting, probing, deleting, or otherwise mutating the namespace.
///
/// Socket directories also contain watch state, journals, and ordinary files.
/// Returning those names as sessions would let a caller treat metadata as a
/// backing id, so non-socket entries (including symlinks) are deliberately
/// ignored. A concurrent unlink is likewise harmless: it was not a usable
/// entry at the point the caller receives this snapshot.
pub fn listSessionSockets(alloc: std.mem.Allocator, io: std.Io, socket_dir: []const u8) !std.ArrayList(SessionSocketEntry) {
    var dir = try std.Io.Dir.openDirAbsolute(io, socket_dir, .{ .iterate = true });
    defer dir.close(io);

    var sockets: std.ArrayList(SessionSocketEntry) = .empty;
    errdefer {
        for (sockets.items) |entry| entry.deinit(alloc);
        sockets.deinit(alloc);
    }

    var iter = dir.iterate();
    while (try iter.next(io)) |entry| {
        // DirEntry.kind reports a symlink as a symlink rather than following
        // it. That is essential: a symlink must never be accepted as a socket
        // authority, even when its target is one.
        if (entry.kind != .unix_domain_socket) continue;
        const name = try alloc.dupe(u8, entry.name);
        errdefer alloc.free(name);
        try sockets.append(alloc, .{ .name = name });
    }
    return sockets;
}

test {
    // Pull in tests from re-exported modules.
    _ = socket;
    _ = ipc;
    _ = util;
    _ = session;
    _ = watch;
}

test "listSessionSockets returns only direct Unix sockets without probing" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const socket_dir = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(socket_dir);
    const socket_path = try socket_mod.getSocketPath(alloc, socket_dir, "live");
    defer alloc.free(socket_path);
    const fd = try socket_mod.createSocket(socket_path);
    defer lib_posix.close(fd);

    try tmp.dir.writeFile(io, .{ .sub_path = "journal.jsonl", .data = "not a socket" });
    try tmp.dir.createDir(io, "logs", .default_dir);

    var entries = try listSessionSockets(alloc, io, socket_dir);
    defer {
        for (entries.items) |entry| entry.deinit(alloc);
        entries.deinit(alloc);
    }

    try std.testing.expectEqual(@as(usize, 1), entries.items.len);
    try std.testing.expectEqualStrings("live", entries.items[0].name);
}
