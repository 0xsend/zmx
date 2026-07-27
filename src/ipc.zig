const std = @import("std");
const posix = std.posix;
const cross = @import("cross.zig");
const socket = @import("socket.zig");
const lib_posix = @import("posix.zig");

pub const Tag = enum(u8) {
    Input = 0,
    Output = 1,
    Resize = 2,
    Detach = 3,
    DetachAll = 4,
    Kill = 5,
    Info = 6,
    Init = 7,
    History = 8,
    Run = 9,
    Ack = 10,
    Switch = 11,
    Write = 12,
    TaskComplete = 13,
    LabelGet = 14,
    LabelSet = 15,
    LabelClear = 16,
    LabelData = 17,
    Send = 18,
    // Non-exhaustive: this enum comes off the wire via bytesToValue and
    // @enumFromInt, so out-of-range values are representable
    // rather than UB. Switches must handle `_` (unknown tag).
    _,
};

comptime {
    if (@typeInfo(Tag).@"enum".is_exhaustive) @compileError(
        "ipc.Tag must stay non-exhaustive -- old daemons rely on `_` to ignore unknown tags",
    );
}

pub const Header = packed struct {
    tag: Tag,
    len: u32,
};

pub const Resize = packed struct {
    rows: u16,
    cols: u16,
    xpixel: u16 = 0,
    ypixel: u16 = 0,
};

pub fn getTerminalSize(fd: i32) Resize {
    var ws: cross.c.struct_winsize = undefined;
    if (cross.c.ioctl(fd, cross.c.TIOCGWINSZ, &ws) == 0 and ws.ws_row > 0 and ws.ws_col > 0) {
        return .{ .rows = ws.ws_row, .cols = ws.ws_col, .xpixel = ws.ws_xpixel, .ypixel = ws.ws_ypixel };
    }
    return .{ .rows = 24, .cols = 120 };
}

pub const MAX_CMD_LEN = 256;
pub const MAX_CWD_LEN = 256;
pub const MAX_TITLE_LEN = 256;

/// Frozen wire shape. Do NOT add fields! New stats go in new `Tag` values
/// so old daemons (whose `_` arm ignores unknown tags) stay reachable.
/// Changing `@sizeOf(Info)` breaks probes against running daemons — keep
/// `decodeInfoPayload` dual-size when the current shape must shrink.
pub const Info = extern struct {
    clients_len: u64,
    pid: i32,
    cmd_len: u16,
    cwd_len: u16,
    cmd: [MAX_CMD_LEN]u8,
    cwd: [MAX_CWD_LEN]u8,
    created_at: u64,
    task_ended_at: u64,
    task_exit_code: u8,
};

/// Pre-title-removal wire shape still spoken by long-lived `attach
/// --release-token` daemons that survive a client upgrade (title now lives
/// only in sox's sidecar). Decode drops the title; never reintroduce it on
/// the current `Info` shape.
pub const InfoWithTitle = extern struct {
    clients_len: u64,
    pid: i32,
    cmd_len: u16,
    cwd_len: u16,
    cmd: [MAX_CMD_LEN]u8,
    cwd: [MAX_CWD_LEN]u8,
    created_at: u64,
    task_ended_at: u64,
    task_exit_code: u8,
    title_len: u16,
    title: [MAX_TITLE_LEN]u8,
};

/// Accept current and pre-title-removal Info payloads. Returns null for any
/// other length so callers can map that to Malformed / InfoSizeMismatch.
pub fn decodeInfoPayload(payload: []const u8) ?Info {
    if (payload.len == @sizeOf(Info)) {
        return std.mem.bytesToValue(Info, payload[0..@sizeOf(Info)]);
    }
    // Per-shell attach servers intentionally outlive the control-plane binary.
    // After title left the wire shape, exact-size-only parsing made every
    // pre-upgrade backing report SocketProbeMalformed on restore. Accept the
    // 808-byte form and strip the title; removable once long-lived attach
    // processes have rolled past the title-removal release.
    if (payload.len == @sizeOf(InfoWithTitle)) {
        const titled = std.mem.bytesToValue(InfoWithTitle, payload[0..@sizeOf(InfoWithTitle)]);
        return .{
            .clients_len = titled.clients_len,
            .pid = titled.pid,
            .cmd_len = titled.cmd_len,
            .cwd_len = titled.cwd_len,
            .cmd = titled.cmd,
            .cwd = titled.cwd,
            .created_at = titled.created_at,
            .task_ended_at = titled.task_ended_at,
            .task_exit_code = titled.task_exit_code,
        };
    }
    return null;
}

pub fn expectedLength(data: []const u8) ?usize {
    if (data.len < @sizeOf(Header)) return null;
    const header = std.mem.bytesToValue(Header, data[0..@sizeOf(Header)]);
    // header.len comes off the wire; widen to usize before adding so a
    // near-u32-max value can't wrap (panic in safe mode, UB in release).
    return @as(usize, @sizeOf(Header)) + @as(usize, header.len);
}

pub fn send(fd: i32, tag: Tag, data: []const u8) !void {
    const header = Header{
        .tag = tag,
        .len = @intCast(data.len),
    };
    const header_bytes = std.mem.asBytes(&header);
    try writeAll(fd, header_bytes);
    if (data.len > 0) {
        try writeAll(fd, data);
    }
}

pub fn appendMessage(
    alloc: std.mem.Allocator,
    list: *std.ArrayList(u8),
    tag: Tag,
    data: []const u8,
) !void {
    const header = Header{
        .tag = tag,
        .len = @intCast(data.len),
    };
    // Guarantee capacity for header + payload in one check to avoid
    // intermediate realloc between the two appends on the hot path.
    try list.ensureTotalCapacity(alloc, list.items.len + @sizeOf(Header) + data.len);
    list.appendSliceAssumeCapacity(std.mem.asBytes(&header));
    if (data.len > 0) {
        list.appendSliceAssumeCapacity(data);
    }
}

fn writeAll(fd: i32, data: []const u8) !void {
    var index: usize = 0;
    while (index < data.len) {
        const n = try lib_posix.write(fd, data[index..]);
        if (n == 0) return error.DiskQuota;
        index += n;
    }
}

pub const Message = struct {
    tag: Tag,
    data: []u8,

    pub fn deinit(self: Message, alloc: std.mem.Allocator) void {
        if (self.data.len > 0) {
            alloc.free(self.data);
        }
    }
};

pub const SocketMsg = struct {
    header: Header,
    payload: []const u8,
};

pub const SocketBuffer = struct {
    buf: std.ArrayList(u8),
    alloc: std.mem.Allocator,
    head: usize,

    pub fn init(alloc: std.mem.Allocator) !SocketBuffer {
        return .{
            .buf = try std.ArrayList(u8).initCapacity(alloc, 4096),
            .alloc = alloc,
            .head = 0,
        };
    }

    pub fn deinit(self: *SocketBuffer) void {
        self.buf.deinit(self.alloc);
    }

    /// Reads from fd into buffer.
    /// Returns number of bytes read.
    /// Propagates error.WouldBlock and other errors to caller.
    /// Returns 0 on EOF.
    pub fn read(self: *SocketBuffer, fd: i32) !usize {
        if (self.head > 0) {
            const remaining = self.buf.items.len - self.head;
            if (remaining > 0) {
                std.mem.copyForwards(u8, self.buf.items[0..remaining], self.buf.items[self.head..]);
                self.buf.items.len = remaining;
            } else {
                self.buf.clearRetainingCapacity();
            }
            self.head = 0;
        }

        var tmp: [4096]u8 = undefined;
        const n = try posix.read(fd, &tmp);
        if (n > 0) {
            try self.buf.appendSlice(self.alloc, tmp[0..n]);
        }
        return n;
    }

    /// Returns the next complete message or `null` when none available.
    /// `buf` is advanced automatically; caller keeps the returned slices
    /// valid until the following `next()` (or `deinit`).
    pub fn next(self: *SocketBuffer) ?SocketMsg {
        const available = self.buf.items[self.head..];
        const total = expectedLength(available) orelse return null;
        if (available.len < total) return null;

        const hdr = std.mem.bytesToValue(Header, available[0..@sizeOf(Header)]);
        const pay = available[@sizeOf(Header)..total];

        self.head += total;
        return .{ .header = hdr, .payload = pay };
    }
};

const ConnectError = error{
    ConnectionRefused,
    Unexpected,
};

/// Connect-only liveness check. Callers that don't read `Info` should use
/// this (not `probeSession`) so they survive `Info` shape changes.
pub fn connectSession(socket_path: []const u8) ConnectError!i32 {
    return socket.sessionConnect(socket_path) catch |err| switch (err) {
        error.ConnectionRefused => return error.ConnectionRefused,
        else => return error.Unexpected,
    };
}

const SessionProbeError = error{
    Timeout,
    ConnectionRefused,
    Unexpected,
    InfoSizeMismatch,
};

/// The returned fd remains nonblocking. Sox reads `info` then closes it.
const SessionProbeResult = struct {
    fd: i32,
    info: Info,
    labels: ?[]const u8,
    alloc: std.mem.Allocator,

    pub fn deinit(self: *const SessionProbeResult) void {
        if (self.labels) |lbl| self.alloc.free(lbl);
        lib_posix.close(self.fd);
    }
};

/// Errors from the sox-facing no-reap exchange. A refused listener is
/// evidence owned by sox; it is never translated into cleanup.
pub const DeadlineProbeError = error{
    SessionAbsent,
    ConnectionRefused,
    Timeout,
    Malformed,
    Transport,
};

/// Absolute deadline measured on a monotonic clock. Shared across connect,
/// write, and read so each step consumes the same remaining budget.
const Deadline = struct {
    io: std.Io,
    start_ns: i96,
    budget_ns: u64,

    fn start(io: std.Io, timeout_ms: u32) Deadline {
        return .{
            .io = io,
            .start_ns = std.Io.Timestamp.now(io, .awake).toNanoseconds(),
            .budget_ns = @as(u64, timeout_ms) * std.time.ns_per_ms,
        };
    }

    fn remainingMs(self: *Deadline) ?i32 {
        const now = std.Io.Timestamp.now(self.io, .awake).toNanoseconds();
        const elapsed: u64 = @intCast(now - self.start_ns);
        if (elapsed >= self.budget_ns) return null;
        const remaining_ns = self.budget_ns - elapsed;
        // `poll` treats 0 as "no wait". Round a nearly-expired budget up so
        // the final attempt still happens.
        const remaining_ms = (remaining_ns + std.time.ns_per_ms - 1) / std.time.ns_per_ms;
        return @intCast(@min(remaining_ms, @as(u64, std.math.maxInt(i32))));
    }
};

fn waitReady(fd: i32, events: i16, deadline: *Deadline) DeadlineProbeError!i16 {
    var fds = [_]posix.pollfd{.{ .fd = fd, .events = events, .revents = 0 }};
    // This loop is bounded by the monotonic absolute deadline. An interrupt
    // retries only with the remaining budget, never the original timeout.
    while (true) {
        const remaining = deadline.remainingMs() orelse return error.Timeout;
        fds[0].revents = 0;
        const count = lib_posix.pollInterruptible(&fds, remaining) catch |err| switch (err) {
            error.SignalInterrupt => continue,
            else => return error.Transport,
        };
        if (count == 0) return error.Timeout;
        if (fds[0].revents & posix.POLL.NVAL != 0) return error.Transport;
        return fds[0].revents;
    }
}

fn connectWithin(socket_path: []const u8, deadline: *Deadline) DeadlineProbeError!i32 {
    // Budget starts before socket creation; refuse work once it is spent.
    if (deadline.remainingMs() == null) return error.Timeout;
    // Raw AF_UNIX connect keeps FileNotFound and ConnectionRefused distinct.
    // Collapsing either into Transport strands sox's roster decision.
    if (socket_path.len == 0) return error.Transport;
    var unix_addr = lib_posix.initUnix(socket_path) catch return error.Transport;
    const fd = lib_posix.socket(
        posix.AF.UNIX,
        posix.SOCK.STREAM | posix.SOCK.NONBLOCK | posix.SOCK.CLOEXEC,
        0,
    ) catch return error.Transport;
    errdefer lib_posix.close(fd);

    lib_posix.connect(fd, &unix_addr.any, unix_addr.getOsSockLen()) catch |err| return switch (err) {
        error.FileNotFound => error.SessionAbsent,
        error.ConnectionRefused => error.ConnectionRefused,
        error.WouldBlock => {
            _ = try waitReady(fd, posix.POLL.OUT, deadline);
            var socket_error: i32 = 0;
            var socket_error_len: lib_posix.socklen_t = @sizeOf(i32);
            lib_posix.getsockopt(
                fd,
                lib_posix.SOL.SOCKET,
                lib_posix.SO.ERROR,
                &socket_error,
                &socket_error_len,
            ) catch return error.Transport;
            return switch (socket_error) {
                0 => fd,
                @intFromEnum(posix.E.CONNREFUSED) => error.ConnectionRefused,
                @intFromEnum(posix.E.NOENT) => error.SessionAbsent,
                else => error.Transport,
            };
        },
        else => error.Transport,
    };
    return fd;
}

fn writeWithin(fd: i32, bytes: []const u8, deadline: *Deadline) DeadlineProbeError!void {
    var written: usize = 0;
    // Bound by payload length; lib_posix.write retries EINTR and each attempt
    // checks the shared deadline before a nonblocking write.
    while (written < bytes.len) {
        if (deadline.remainingMs() == null) return error.Timeout;
        const count = lib_posix.write(fd, bytes[written..]) catch |err| switch (err) {
            error.WouldBlock => {
                const events = try waitReady(fd, posix.POLL.OUT, deadline);
                if (events & (posix.POLL.ERR | posix.POLL.HUP) != 0) return error.Transport;
                continue;
            },
            else => return error.Transport,
        };
        if (count == 0) return error.Transport;
        written += count;
    }
}

fn sendWithin(fd: i32, tag: Tag, payload: []const u8, deadline: *Deadline) DeadlineProbeError!void {
    const header = Header{ .tag = tag, .len = @intCast(payload.len) };
    try writeWithin(fd, std.mem.asBytes(&header), deadline);
    try writeWithin(fd, payload, deadline);
}

fn readInfoWithin(alloc: std.mem.Allocator, fd: i32, deadline: *Deadline) DeadlineProbeError!Info {
    var buffer = SocketBuffer.init(alloc) catch return error.Transport;
    defer buffer.deinit();
    // Bounded by the absolute deadline via waitReady; no unbounded spin.
    while (true) {
        // Drain complete messages before sleeping; the daemon can coalesce
        // frames and a readable HUP must not discard a complete Info frame.
        while (buffer.next()) |message| {
            if (message.header.tag != .Info) continue;
            return decodeInfoPayload(message.payload) orelse return error.Malformed;
        }
        const events = try waitReady(fd, posix.POLL.IN, deadline);
        if (events & posix.POLL.ERR != 0) return error.Transport;
        if (events & posix.POLL.IN != 0) {
            const n = buffer.read(fd) catch |err| switch (err) {
                error.WouldBlock => continue,
                else => return error.Transport,
            };
            if (n == 0) return error.Transport;
            continue;
        }
        // HUP without readable data is EOF; the IN branch above drains
        // simultaneous POLLIN|POLLHUP first.
        if (events & posix.POLL.HUP != 0) return error.Transport;
    }
}

/// One absolute-deadline, non-mutating Info exchange. The deadline starts
/// before socket creation and covers connect, framed request write, and the
/// complete framed response. It never creates, unlinks, or reaps a socket.
pub fn probeSessionWithin(
    alloc: std.mem.Allocator,
    io: std.Io,
    socket_path: []const u8,
    timeout_ms: u32,
) DeadlineProbeError!SessionProbeResult {
    var deadline = Deadline.start(io, timeout_ms);
    const fd = try connectWithin(socket_path, &deadline);
    errdefer lib_posix.close(fd);
    try sendWithin(fd, .Info, "", &deadline);
    const info = try readInfoWithin(alloc, fd, &deadline);
    return .{
        .fd = fd,
        .info = info,
        .labels = null,
        .alloc = alloc,
    };
}

/// Send Info then Kill under one deadline. A successful write is deliberately
/// NOT death proof; sox re-observes the backing before changing its roster.
pub fn killSessionWithin(
    alloc: std.mem.Allocator,
    io: std.Io,
    socket_path: []const u8,
    timeout_ms: u32,
) DeadlineProbeError!void {
    var deadline = Deadline.start(io, timeout_ms);
    const fd = try connectWithin(socket_path, &deadline);
    defer lib_posix.close(fd);
    try sendWithin(fd, .Info, "", &deadline);
    _ = try readInfoWithin(alloc, fd, &deadline);
    try sendWithin(fd, .Kill, "", &deadline);
}

pub fn probeSession(
    alloc: std.mem.Allocator,
    socket_path: []const u8,
) SessionProbeError!SessionProbeResult {
    const timeout_ms = 1000;
    const fd = try connectSession(socket_path);
    errdefer lib_posix.close(fd);

    send(fd, .Info, "") catch return error.Unexpected;
    send(fd, .LabelGet, "") catch {};

    var poll_fds = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.IN, .revents = 0 }};
    const poll_result = posix.poll(&poll_fds, timeout_ms) catch return error.Unexpected;
    if (poll_result == 0) {
        return error.Timeout;
    }

    var sb = SocketBuffer.init(alloc) catch return error.Unexpected;
    defer sb.deinit();

    const n = sb.read(fd) catch return error.Unexpected;
    if (n == 0) return error.Unexpected;

    var info_result: ?Info = null;
    var labels: ?[]const u8 = null;
    errdefer if (labels) |lbl| alloc.free(lbl);

    while (true) {
        if (sb.next()) |msg| {
            if (msg.header.tag == .Info) {
                info_result = decodeInfoPayload(msg.payload) orelse return error.InfoSizeMismatch;
            }
            if (msg.header.tag == .LabelData) {
                labels = alloc.dupe(u8, msg.payload) catch null;
            }

            if (info_result != null and labels != null) break;
            continue;
        }

        // No complete message available, wait for more data
        const more = posix.poll(&poll_fds, 50) catch break;
        if (more == 0) break;
        const n_read = sb.read(fd) catch break;
        if (n_read == 0) break;
    }

    if (info_result) |info| {
        return .{
            .fd = fd,
            .info = info,
            .labels = labels,
            .alloc = alloc,
        };
    }
    return error.Unexpected;
}

//  WIRE PROTOCOL FREEZE: read before "fixing" any test below.
//
//  Changing these constants does not fix the test; it breaks every
//  running daemon for every user until they `pkill -f zmx`.
//
//  Need a new field?   → add a new `Tag` value (next free integer).
//  Need to remove one? → don't. Reserve the integer, stop sending it.
test "Info wire size is frozen" {
    try std.testing.expectEqual(@as(usize, 552), @sizeOf(Info));
    // Pre-title-removal daemons still answer with this size on upgrade skew.
    try std.testing.expectEqual(@as(usize, 808), @sizeOf(InfoWithTitle));
    // packed struct{u8,u32} backs to u40 → @sizeOf rounds to 8, not 5.
    try std.testing.expectEqual(@as(usize, 8), @sizeOf(Header));
}

test "decodeInfoPayload accepts current and pre-title-removal layouts" {
    var info = Info{
        .clients_len = 2,
        .pid = 42,
        .cmd_len = 4,
        .cwd_len = 5,
        .cmd = [_]u8{0} ** MAX_CMD_LEN,
        .cwd = [_]u8{0} ** MAX_CWD_LEN,
        .created_at = 123,
        .task_ended_at = 456,
        .task_exit_code = 7,
    };
    @memcpy(info.cmd[0..info.cmd_len], "echo");
    @memcpy(info.cwd[0..info.cwd_len], "/work");

    const decoded = decodeInfoPayload(std.mem.asBytes(&info)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(info.clients_len, decoded.clients_len);
    try std.testing.expectEqual(info.pid, decoded.pid);
    try std.testing.expectEqual(info.cmd_len, decoded.cmd_len);
    try std.testing.expectEqual(info.cwd_len, decoded.cwd_len);
    try std.testing.expectEqual(info.created_at, decoded.created_at);
    try std.testing.expectEqual(info.task_ended_at, decoded.task_ended_at);
    try std.testing.expectEqual(info.task_exit_code, decoded.task_exit_code);
    try std.testing.expectEqualStrings(info.cmd[0..info.cmd_len], decoded.cmd[0..decoded.cmd_len]);
    try std.testing.expectEqualStrings(info.cwd[0..info.cwd_len], decoded.cwd[0..decoded.cwd_len]);

    const title = "dev window";
    var titled = InfoWithTitle{
        .clients_len = 3,
        .pid = 99,
        .cmd_len = 3,
        .cwd_len = 4,
        .cmd = [_]u8{0} ** MAX_CMD_LEN,
        .cwd = [_]u8{0} ** MAX_CWD_LEN,
        .created_at = 321,
        .task_ended_at = 654,
        .task_exit_code = 8,
        .title_len = @intCast(title.len),
        .title = [_]u8{0} ** MAX_TITLE_LEN,
    };
    @memcpy(titled.cmd[0..titled.cmd_len], "top");
    @memcpy(titled.cwd[0..titled.cwd_len], "/tmp");
    @memcpy(titled.title[0..titled.title_len], title);

    const decoded_titled = decodeInfoPayload(std.mem.asBytes(&titled)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(titled.clients_len, decoded_titled.clients_len);
    try std.testing.expectEqual(titled.pid, decoded_titled.pid);
    try std.testing.expectEqual(titled.cmd_len, decoded_titled.cmd_len);
    try std.testing.expectEqual(titled.cwd_len, decoded_titled.cwd_len);
    try std.testing.expectEqual(titled.created_at, decoded_titled.created_at);
    try std.testing.expectEqual(titled.task_ended_at, decoded_titled.task_ended_at);
    try std.testing.expectEqual(titled.task_exit_code, decoded_titled.task_exit_code);
    try std.testing.expectEqualStrings(titled.cmd[0..titled.cmd_len], decoded_titled.cmd[0..decoded_titled.cmd_len]);
    try std.testing.expectEqualStrings(titled.cwd[0..titled.cwd_len], decoded_titled.cwd[0..decoded_titled.cwd_len]);

    try std.testing.expect(decodeInfoPayload(std.mem.asBytes(&info)[0 .. @sizeOf(Info) - 1]) == null);
    try std.testing.expect(decodeInfoPayload(std.mem.asBytes(&titled)[0 .. @sizeOf(InfoWithTitle) - 1]) == null);
}

test "Tag wire values are frozen" {
    inline for (.{
        .{ Tag.Input, 0 },     .{ Tag.Output, 1 },        .{ Tag.Resize, 2 },
        .{ Tag.Detach, 3 },    .{ Tag.DetachAll, 4 },     .{ Tag.Kill, 5 },
        .{ Tag.Info, 6 },      .{ Tag.Init, 7 },          .{ Tag.History, 8 },
        .{ Tag.Run, 9 },       .{ Tag.Ack, 10 },          .{ Tag.Switch, 11 },
        .{ Tag.Write, 12 },    .{ Tag.TaskComplete, 13 }, .{ Tag.LabelGet, 14 },
        .{ Tag.LabelSet, 15 }, .{ Tag.LabelClear, 16 },   .{ Tag.LabelData, 17 },
        .{ Tag.Send, 18 },
    }) |p| try std.testing.expectEqual(@as(u8, p[1]), @intFromEnum(p[0]));
}

pub fn roundTripForTag(
    alloc: std.mem.Allocator,
    socket_path: []const u8,
    request_tag: Tag,
    payload: []const u8,
    expected_tag: Tag,
) SessionProbeError![]u8 {
    const timeout_ms = 1000;
    const fd = try connectSession(socket_path);
    defer lib_posix.close(fd);

    send(fd, request_tag, payload) catch return error.Unexpected;

    var poll_fds = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.IN, .revents = 0 }};
    const poll_result = posix.poll(&poll_fds, timeout_ms) catch return error.Unexpected;
    if (poll_result == 0) return error.Timeout;

    var sb = SocketBuffer.init(alloc) catch return error.Unexpected;
    defer sb.deinit();

    const n = sb.read(fd) catch return error.Unexpected;
    if (n == 0) return error.Unexpected;

    while (sb.next()) |msg| {
        if (msg.header.tag == expected_tag) {
            return alloc.dupe(u8, msg.payload) catch return error.Unexpected;
        }
    }
    return error.Unexpected;
}

test "zeroed Info has no stack garbage in wire bytes" {
    var info = std.mem.zeroes(Info);
    info.clients_len = 3;
    info.pid = 999;
    info.task_exit_code = 7;
    const bytes = std.mem.asBytes(&info);
    // Tail padding after task_exit_code must be zero (asBytes ships it).
    const last_field_end = @offsetOf(Info, "task_exit_code") + @sizeOf(u8);
    for (bytes[last_field_end..]) |b| try std.testing.expectEqual(@as(u8, 0), b);
}

// --- U4 deadline-bounded non-reaping probe/kill tests ---

fn testSocketPath(alloc: std.mem.Allocator, io: std.Io, tmp: *std.testing.TmpDir, name: []const u8) ![]u8 {
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    return std.fs.path.join(alloc, &.{ root, name });
}

fn createSocketWithBacklog(path: []const u8, backlog: u31) !posix.fd_t {
    const fd = try lib_posix.socket(posix.AF.UNIX, posix.SOCK.STREAM | posix.SOCK.CLOEXEC, 0);
    errdefer lib_posix.close(fd);
    var unix_addr = try lib_posix.initUnix(path);
    try lib_posix.bind(fd, &unix_addr.any, unix_addr.getOsSockLen());
    try lib_posix.listen(fd, backlog);
    return fd;
}

// HONESTY NOTE — this test has never been observed red on macOS. Reverting the
// `SOCK.NONBLOCK` fix leaves it passing (only its `writeWithin` sibling turns
// red), because Darwin's AF_UNIX accept queue would not stay saturated even
// with 64 retained non-blocking fillers. It is therefore a bounded regression
// guard for platforms where a blocking `connect` can genuinely stall — not
// evidence that the connect path is deadline-bounded here. Do not cite it as
// coverage; the proven oracle for this fix is "writeWithin bounds a
// non-draining peer".
test "probeSessionWithin bounds a saturated listener backlog" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testSocketPath(alloc, io, &tmp, "backlog.sock");
    defer alloc.free(path);
    const listener = try createSocketWithBacklog(path, 0);
    defer std.Io.Dir.deleteFileAbsolute(io, path) catch {};

    var unix_addr = try lib_posix.initUnix(path);
    var fillers: [64]posix.fd_t = undefined;
    var fillers_len: usize = 0;
    defer for (fillers[0..fillers_len]) |fd| lib_posix.close(fd);
    for (&fillers) |*filler| {
        filler.* = try lib_posix.socket(
            posix.AF.UNIX,
            posix.SOCK.STREAM | posix.SOCK.NONBLOCK | posix.SOCK.CLOEXEC,
            0,
        );
        lib_posix.connect(filler.*, &unix_addr.any, unix_addr.getOsSockLen()) catch |err| switch (err) {
            error.WouldBlock => {},
            else => return err,
        };
        fillers_len += 1;
    }

    const Probe = struct {
        alloc: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        completed: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
        result: ?DeadlineProbeError = null,

        fn run(self: *@This()) void {
            const probe = probeSessionWithin(self.alloc, self.io, self.path, 150);
            if (probe) |value| {
                value.deinit();
            } else |err| {
                self.result = err;
            }
            self.completed.store(true, .release);
        }
    };
    var probe = Probe{ .alloc = alloc, .io = io, .path = path };
    const thread = try std.Thread.spawn(.{}, Probe.run, .{&probe});

    std.Io.sleep(io, std.Io.Duration.fromMilliseconds(350), .real) catch {};
    const completed_within_bound = probe.completed.load(.acquire);
    lib_posix.close(listener);
    thread.join();

    // A blocking connect remains stuck behind the unaccepted filler. Release
    // the listener only after measuring so a red run can still join cleanly.
    try std.testing.expect(completed_within_bound);
    try std.testing.expectEqual(error.Timeout, probe.result.?);
}

test "writeWithin bounds a non-draining peer" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testSocketPath(alloc, io, &tmp, "write-stall.sock");
    defer alloc.free(path);
    const listener = try socket.createSocket(path);
    defer lib_posix.close(listener);
    defer std.Io.Dir.deleteFileAbsolute(io, path) catch {};

    const Server = struct {
        fd: posix.fd_t,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.serve() catch |err| {
                self.err = err;
            };
        }

        fn serve(self: *@This()) !void {
            var poll_fds = [_]posix.pollfd{.{ .fd = self.fd, .events = posix.POLL.IN, .revents = 0 }};
            if (try posix.poll(&poll_fds, 1_000) == 0) return error.Timeout;
            const client = try lib_posix.accept(self.fd, null, null, posix.SOCK.CLOEXEC);
            defer lib_posix.close(client);
            // Keep the accepted socket open but never drain the peer's write.
            std.Io.sleep(std.testing.io, std.Io.Duration.fromMilliseconds(400), .real) catch {};
        }
    };
    var server = Server{ .fd = listener };
    const thread = try std.Thread.spawn(.{}, Server.run, .{&server});

    // Exercise the production connection path: it retains nonblocking mode.
    var connect_deadline = Deadline.start(io, 1_000);
    const client = try connectWithin(path, &connect_deadline);
    defer lib_posix.close(client);

    const payload = try alloc.alloc(u8, 8 * 1024 * 1024);
    defer alloc.free(payload);
    @memset(payload, 0xA5);
    var deadline = Deadline.start(io, 50);
    const start = std.Io.Timestamp.now(io, .awake);
    const result = writeWithin(client, payload, &deadline);
    const elapsed_ms = std.Io.Timestamp.now(io, .awake).toMilliseconds() - start.toMilliseconds();

    try std.testing.expect(elapsed_ms >= 0);
    try std.testing.expect(elapsed_ms < 300);
    try std.testing.expectError(error.Timeout, result);
    thread.join();
    try std.testing.expect(server.err == null);
}

test "probeSessionWithin deadline bounds a non-answering Info peer" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testSocketPath(alloc, io, &tmp, "silent.sock");
    defer alloc.free(path);
    const listener = try socket.createSocket(path);
    defer std.Io.Dir.deleteFileAbsolute(io, path) catch {};

    const Server = struct {
        fd: posix.fd_t,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.serve() catch |err| {
                self.err = err;
            };
        }

        fn serve(self: *@This()) !void {
            defer lib_posix.close(self.fd);
            var poll_fds = [_]posix.pollfd{.{ .fd = self.fd, .events = posix.POLL.IN, .revents = 0 }};
            if (try posix.poll(&poll_fds, 1_000) == 0) return error.Timeout;
            const client = try lib_posix.accept(self.fd, null, null, posix.SOCK.CLOEXEC);
            defer lib_posix.close(client);
            // Hold the connection without answering Info so the client deadline fires.
            std.Io.sleep(std.testing.io, std.Io.Duration.fromMilliseconds(100), .real) catch {};
        }
    };
    var server = Server{ .fd = listener };
    const thread = try std.Thread.spawn(.{}, Server.run, .{&server});

    const start = std.Io.Timestamp.now(io, .awake);
    const result = probeSessionWithin(alloc, io, path, 50);
    const elapsed_ms = std.Io.Timestamp.now(io, .awake).toMilliseconds() - start.toMilliseconds();

    try std.testing.expectError(error.Timeout, result);
    // Bound: must not hang past a generous multiple of the budget.
    try std.testing.expect(elapsed_ms >= 0);
    try std.testing.expect(elapsed_ms < 500);
    thread.join();
    try std.testing.expect(server.err == null);
}

fn interruptPollingThread(_: posix.SIG, _: *const posix.siginfo_t, _: ?*anyopaque) callconv(.c) void {}

test "probeSessionWithin recomputes its poll budget after EINTR" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testSocketPath(alloc, io, &tmp, "interruptible-poll.sock");
    defer alloc.free(path);
    const listener = try socket.createSocket(path);
    defer std.Io.Dir.deleteFileAbsolute(io, path) catch {};

    const Server = struct {
        fd: posix.fd_t,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.serve() catch |err| {
                self.err = err;
            };
        }

        fn serve(self: *@This()) !void {
            defer lib_posix.close(self.fd);
            var poll_fds = [_]posix.pollfd{.{ .fd = self.fd, .events = posix.POLL.IN, .revents = 0 }};
            if (try posix.poll(&poll_fds, 1_000) == 0) return error.Timeout;
            const client = try lib_posix.accept(self.fd, null, null, posix.SOCK.CLOEXEC);
            defer lib_posix.close(client);
            // Accept but never answer Info, leaving the client in waitReady.
            std.Io.sleep(std.testing.io, std.Io.Duration.fromMilliseconds(1_000), .real) catch {};
        }
    };
    var server = Server{ .fd = listener };
    const server_thread = try std.Thread.spawn(.{}, Server.run, .{&server});
    defer server_thread.join();

    const Probe = struct {
        alloc: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        completed: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
        result: ?DeadlineProbeError = null,
        elapsed_ms: i64 = 0,

        fn run(self: *@This()) void {
            const start = std.Io.Timestamp.now(self.io, .awake);
            const probe = probeSessionWithin(self.alloc, self.io, self.path, 150);
            self.elapsed_ms = std.Io.Timestamp.now(self.io, .awake).toMilliseconds() - start.toMilliseconds();
            if (probe) |value| {
                value.deinit();
            } else |err| {
                self.result = err;
            }
            self.completed.store(true, .release);
        }
    };
    var probe = Probe{ .alloc = alloc, .io = io, .path = path };
    const probe_thread = try std.Thread.spawn(.{}, Probe.run, .{&probe});
    var probe_joined = false;
    errdefer if (!probe_joined) probe_thread.join();

    // Do not set SA.RESTART: each targeted SIGUSR1 must interrupt poll so the
    // test distinguishes a fixed deadline from a restarted full timeout.
    const action: posix.Sigaction = .{
        .handler = .{ .sigaction = interruptPollingThread },
        .mask = posix.sigemptyset(),
        .flags = posix.SA.SIGINFO,
    };
    var previous_action: posix.Sigaction = undefined;
    posix.sigaction(posix.SIG.USR1, &action, &previous_action);
    defer posix.sigaction(posix.SIG.USR1, &previous_action, null);

    var signal_attempts: u8 = 0;
    while (signal_attempts < 15 and !probe.completed.load(.acquire)) : (signal_attempts += 1) {
        std.Io.sleep(io, std.Io.Duration.fromMilliseconds(20), .real) catch {};
        if (probe.completed.load(.acquire)) break;
        const signal_result = std.c.pthread_kill(probe_thread.getHandle(), posix.SIG.USR1);
        try std.testing.expectEqual(@as(c_int, 0), signal_result);
    }

    probe_thread.join();
    probe_joined = true;
    // The old std.posix.poll path starts a new 150 ms wait for every EINTR.
    try std.testing.expectEqual(error.Timeout, probe.result.?);
    try std.testing.expect(probe.elapsed_ms >= 0);
    try std.testing.expect(probe.elapsed_ms < 300);
}

test "probeSessionWithin distinguishes ConnectionRefused from SessionAbsent" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const refused_path = try testSocketPath(alloc, io, &tmp, "refused.sock");
    defer alloc.free(refused_path);
    // Bind + listen, then close the listener leaving the path in place.
    // Connect then yields ECONNREFUSED — positive death proof, not absence.
    const listener = try socket.createSocket(refused_path);
    lib_posix.close(listener);
    defer std.Io.Dir.deleteFileAbsolute(io, refused_path) catch {};

    try std.testing.expectError(
        error.ConnectionRefused,
        probeSessionWithin(alloc, io, refused_path, 200),
    );

    const absent_path = try testSocketPath(alloc, io, &tmp, "absent.sock");
    defer alloc.free(absent_path);
    try std.testing.expectError(
        error.SessionAbsent,
        probeSessionWithin(alloc, io, absent_path, 200),
    );
}

test "probeSessionWithin does not remove the socket file" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // Successful probe path: answering peer.
    const live_path = try testSocketPath(alloc, io, &tmp, "live.sock");
    defer alloc.free(live_path);
    const live_listener = try socket.createSocket(live_path);
    defer std.Io.Dir.deleteFileAbsolute(io, live_path) catch {};

    const LiveServer = struct {
        fd: posix.fd_t,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.serve() catch |err| {
                self.err = err;
            };
        }

        fn serve(self: *@This()) !void {
            defer lib_posix.close(self.fd);
            var poll_fds = [_]posix.pollfd{.{ .fd = self.fd, .events = posix.POLL.IN, .revents = 0 }};
            if (try posix.poll(&poll_fds, 2_000) == 0) return error.Timeout;
            const client = try lib_posix.accept(self.fd, null, null, posix.SOCK.CLOEXEC);
            defer lib_posix.close(client);

            // Drain the Info request then reply with a full Info frame.
            var drain: [64]u8 = undefined;
            _ = posix.read(client, &drain) catch {};
            var info = std.mem.zeroes(Info);
            info.pid = 42;
            const header = Header{ .tag = .Info, .len = @intCast(@sizeOf(Info)) };
            _ = try lib_posix.write(client, std.mem.asBytes(&header));
            _ = try lib_posix.write(client, std.mem.asBytes(&info));
        }
    };
    var live_server = LiveServer{ .fd = live_listener };
    const live_thread = try std.Thread.spawn(.{}, LiveServer.run, .{&live_server});
    {
        const probe = try probeSessionWithin(alloc, io, live_path, 1_000);
        defer lib_posix.close(probe.fd);
        try std.testing.expectEqual(@as(i32, 42), probe.info.pid);
    }
    live_thread.join();
    try std.testing.expect(live_server.err == null);
    // Path must still exist after a successful probe.
    try std.Io.Dir.accessAbsolute(io, live_path, .{});

    // Refused path: bind+listen then close listener, path remains.
    const refused_path = try testSocketPath(alloc, io, &tmp, "keep-refused.sock");
    defer alloc.free(refused_path);
    const refused_listener = try socket.createSocket(refused_path);
    lib_posix.close(refused_listener);
    defer std.Io.Dir.deleteFileAbsolute(io, refused_path) catch {};

    try std.testing.expectError(
        error.ConnectionRefused,
        probeSessionWithin(alloc, io, refused_path, 200),
    );
    try std.Io.Dir.accessAbsolute(io, refused_path, .{});
}

test "probeSessionWithin accepts pre-title-removal Info payload (upgrade skew)" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try testSocketPath(alloc, io, &tmp, "titled.sock");
    defer alloc.free(path);
    const listener = try socket.createSocket(path);
    defer std.Io.Dir.deleteFileAbsolute(io, path) catch {};

    const Server = struct {
        fd: posix.fd_t,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.serve() catch |err| {
                self.err = err;
            };
        }

        fn serve(self: *@This()) !void {
            defer lib_posix.close(self.fd);
            var poll_fds = [_]posix.pollfd{.{ .fd = self.fd, .events = posix.POLL.IN, .revents = 0 }};
            if (try posix.poll(&poll_fds, 2_000) == 0) return error.Timeout;
            const client = try lib_posix.accept(self.fd, null, null, posix.SOCK.CLOEXEC);
            defer lib_posix.close(client);
            var drain: [64]u8 = undefined;
            _ = posix.read(client, &drain) catch {};
            var titled = std.mem.zeroes(InfoWithTitle);
            titled.pid = 77;
            titled.clients_len = 1;
            titled.title_len = 5;
            @memcpy(titled.title[0..5], "shell");
            const header = Header{ .tag = .Info, .len = @intCast(@sizeOf(InfoWithTitle)) };
            _ = try lib_posix.write(client, std.mem.asBytes(&header));
            _ = try lib_posix.write(client, std.mem.asBytes(&titled));
        }
    };
    var server = Server{ .fd = listener };
    const thread = try std.Thread.spawn(.{}, Server.run, .{&server});
    {
        const probe = try probeSessionWithin(alloc, io, path, 1_000);
        defer lib_posix.close(probe.fd);
        try std.testing.expectEqual(@as(i32, 77), probe.info.pid);
        try std.testing.expectEqual(@as(u64, 1), probe.info.clients_len);
    }
    thread.join();
    try std.testing.expect(server.err == null);
}

test "probeSessionWithin rejects short or oversized Info payload as Malformed" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const short_path = try testSocketPath(alloc, io, &tmp, "short.sock");
    defer alloc.free(short_path);
    const short_listener = try socket.createSocket(short_path);
    defer std.Io.Dir.deleteFileAbsolute(io, short_path) catch {};

    const ShortServer = struct {
        fd: posix.fd_t,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.serve() catch |err| {
                self.err = err;
            };
        }

        fn serve(self: *@This()) !void {
            defer lib_posix.close(self.fd);
            var poll_fds = [_]posix.pollfd{.{ .fd = self.fd, .events = posix.POLL.IN, .revents = 0 }};
            if (try posix.poll(&poll_fds, 2_000) == 0) return error.Timeout;
            const client = try lib_posix.accept(self.fd, null, null, posix.SOCK.CLOEXEC);
            defer lib_posix.close(client);
            var drain: [64]u8 = undefined;
            _ = posix.read(client, &drain) catch {};
            // Complete framed message whose payload length is not a known Info size.
            const header = Header{ .tag = .Info, .len = 10 };
            _ = try lib_posix.write(client, std.mem.asBytes(&header));
            _ = try lib_posix.write(client, "shortpayld");
        }
    };
    var short_server = ShortServer{ .fd = short_listener };
    const short_thread = try std.Thread.spawn(.{}, ShortServer.run, .{&short_server});
    try std.testing.expectError(
        error.Malformed,
        probeSessionWithin(alloc, io, short_path, 1_000),
    );
    short_thread.join();
    try std.testing.expect(short_server.err == null);

    const over_path = try testSocketPath(alloc, io, &tmp, "over.sock");
    defer alloc.free(over_path);
    const over_listener = try socket.createSocket(over_path);
    defer std.Io.Dir.deleteFileAbsolute(io, over_path) catch {};

    const OverServer = struct {
        fd: posix.fd_t,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.serve() catch |err| {
                self.err = err;
            };
        }

        fn serve(self: *@This()) !void {
            defer lib_posix.close(self.fd);
            var poll_fds = [_]posix.pollfd{.{ .fd = self.fd, .events = posix.POLL.IN, .revents = 0 }};
            if (try posix.poll(&poll_fds, 2_000) == 0) return error.Timeout;
            const client = try lib_posix.accept(self.fd, null, null, posix.SOCK.CLOEXEC);
            defer lib_posix.close(client);
            var drain: [64]u8 = undefined;
            _ = posix.read(client, &drain) catch {};
            // Neither current (552) nor pre-title (808) — still Malformed.
            var fat: [@sizeOf(Info) + 8]u8 = undefined;
            @memset(&fat, 0xAB);
            const header = Header{ .tag = .Info, .len = @intCast(fat.len) };
            _ = try lib_posix.write(client, std.mem.asBytes(&header));
            _ = try lib_posix.write(client, &fat);
        }
    };
    var over_server = OverServer{ .fd = over_listener };
    const over_thread = try std.Thread.spawn(.{}, OverServer.run, .{&over_server});
    try std.testing.expectError(
        error.Malformed,
        probeSessionWithin(alloc, io, over_path, 1_000),
    );
    over_thread.join();
    try std.testing.expect(over_server.err == null);
}

test "killSessionWithin Info-then-Kill times out on a non-answering peer" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testSocketPath(alloc, io, &tmp, "kill-silent.sock");
    defer alloc.free(path);
    const listener = try socket.createSocket(path);
    defer std.Io.Dir.deleteFileAbsolute(io, path) catch {};

    const Server = struct {
        fd: posix.fd_t,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.serve() catch |err| {
                self.err = err;
            };
        }

        fn serve(self: *@This()) !void {
            defer lib_posix.close(self.fd);
            var poll_fds = [_]posix.pollfd{.{ .fd = self.fd, .events = posix.POLL.IN, .revents = 0 }};
            if (try posix.poll(&poll_fds, 1_000) == 0) return error.Timeout;
            const client = try lib_posix.accept(self.fd, null, null, posix.SOCK.CLOEXEC);
            defer lib_posix.close(client);
            std.Io.sleep(std.testing.io, std.Io.Duration.fromMilliseconds(100), .real) catch {};
        }
    };
    var server = Server{ .fd = listener };
    const thread = try std.Thread.spawn(.{}, Server.run, .{&server});

    try std.testing.expectError(
        error.Timeout,
        killSessionWithin(alloc, io, path, 50),
    );
    thread.join();
    try std.testing.expect(server.err == null);
}
