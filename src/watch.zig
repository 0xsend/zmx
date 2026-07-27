const std = @import("std");
const posix = std.posix;
const lib_posix = @import("posix.zig");
const ipc = @import("ipc.zig");
const socket = @import("socket.zig");
const util = @import("util.zig");

/// The watch hub uses tag value 11, which was named `watch_tag` on the fork.
/// Upstream's enum names the same value `.Switch`; using `@enumFromInt`
/// keeps the wire byte identical without depending on the name.
///
/// Exported because sox reimplements this hub's connection handling locally
/// (`LocalWatchHubConnection`) and must frame with the identical value. Two
/// constants that have to agree is the bug this prevents: the byte is the
/// protocol, so it gets exactly one definition.
///
/// The value is deliberately *not* moved off 11 to dodge the `.Switch`
/// overlap. The two meanings live on different sockets — watch payload on the
/// hub socket, session-switch on a PTY daemon socket — and a daemon that
/// ignores tag 11 behaves exactly as the pre-rebase fork did, so moving it
/// would break the deployed hub wire to fix nothing.
pub const watch_tag: ipc.Tag = @enumFromInt(11);

pub const default_queue_max: usize = 256;
pub const hub_dir_name = "watch";
pub const hub_socket_name = "hub.sock";
pub const death_journal_file_name = "deaths.jsonl";
pub const death_journal_lock_name = "deaths.lock";
const death_journal_cursor_file_name = "deaths.cursor";

pub const Request = struct {
    prefix: []const u8,
    subscriber: []const u8,
    since: u64 = 0,
};

pub const ShellMeta = struct {
    name: []const u8,
    pid: i32,
    clients: u32,
    created_at: i64,
    start_dir: []const u8,
    cmd: []const u8,
};

pub const ShellDied = struct {
    name: []const u8,
    exit_code: ?ExitCode = null,
    cursor: ?u64 = null,
    ts: ?i64 = null,
};

pub const ExitCode = union(enum) {
    code: i32,
    signal: i32,
};

pub const DeathJournalEntry = struct {
    cursor: u64,
    died: ShellDied,
};

pub const ShellClientsChanged = struct {
    name: []const u8,
    clients: u32,
};

pub const ShellDetached = struct {
    name: []const u8,
    ts: ?i64 = null,
};

pub const Event = union(enum) {
    snapshot_begin: struct { sub_id: []const u8 },
    shell: ShellMeta,
    snapshot_end: struct { sub_id: []const u8 },
    shell_created: ShellMeta,
    shell_died: ShellDied,
    shell_clients_changed: ShellClientsChanged,
    shell_detached: ShellDetached,
    overflow,
};

pub const PublishRequest = union(enum) {
    shell_created: ShellMeta,
    shell_died: ShellDied,
    shell_clients_changed: ShellClientsChanged,
    shell_detached: ShellDetached,
};

pub const Subscriber = struct {
    alloc: std.mem.Allocator,
    prefix: []u8,
    sub_id: []u8,
    queue_max: usize,
    closed: bool = false,
    messages: std.ArrayList([]u8),
    next_message_index: usize = 0,

    pub fn deinit(self: *Subscriber) void {
        for (self.messages.items[self.next_message_index..]) |msg| {
            self.alloc.free(msg);
        }
        self.messages.deinit(self.alloc);
        self.alloc.free(self.prefix);
        self.alloc.free(self.sub_id);
    }

    pub fn drainOwnedMessages(self: *Subscriber, alloc: std.mem.Allocator) !std.ArrayList([]u8) {
        var out: std.ArrayList([]u8) = .empty;
        try out.appendSlice(alloc, self.messages.items[self.next_message_index..]);
        self.messages.clearRetainingCapacity();
        self.next_message_index = 0;
        return out;
    }

    fn markOverflow(self: *Subscriber) !void {
        if (self.closed) return;
        for (self.messages.items[self.next_message_index..]) |msg| {
            self.alloc.free(msg);
        }
        self.messages.clearRetainingCapacity();
        self.next_message_index = 0;
        try self.messages.append(self.alloc, try encodeEvent(self.alloc, .overflow));
        self.closed = true;
    }

    fn enqueue(self: *Subscriber, event: Event) !void {
        if (self.closed) return;
        if (self.messages.items.len >= self.queue_max) {
            return self.markOverflow();
        }

        try self.messages.append(self.alloc, try encodeEvent(self.alloc, event));
    }
};

pub const Fanout = struct {
    alloc: std.mem.Allocator,
    subscribers: std.ArrayList(*Subscriber),
    next_sub_id: u64 = 1,

    pub fn init(alloc: std.mem.Allocator) Fanout {
        return .{
            .alloc = alloc,
            .subscribers = .empty,
        };
    }

    pub fn deinit(self: *Fanout) void {
        for (self.subscribers.items) |subscriber| {
            subscriber.deinit();
            self.alloc.destroy(subscriber);
        }
        self.subscribers.deinit(self.alloc);
    }

    pub fn subscribe(
        self: *Fanout,
        request: Request,
        snapshot_shells: []const ShellMeta,
        journal_tail: []const DeathJournalEntry,
    ) !*Subscriber {
        const subscriber = try self.alloc.create(Subscriber);
        errdefer self.alloc.destroy(subscriber);

        const sub_id = try std.fmt.allocPrint(self.alloc, "sub-{x}", .{self.next_sub_id});
        errdefer self.alloc.free(sub_id);
        self.next_sub_id += 1;

        subscriber.* = .{
            .alloc = self.alloc,
            .prefix = try self.alloc.dupe(u8, request.prefix),
            .sub_id = sub_id,
            .queue_max = queueMaxFromEnv(),
            .messages = .empty,
        };
        errdefer self.alloc.free(subscriber.prefix);
        errdefer subscriber.messages.deinit(self.alloc);

        try subscriber.enqueue(.{ .snapshot_begin = .{ .sub_id = subscriber.sub_id } });
        for (snapshot_shells) |meta| {
            if (!prefixMatches(subscriber.prefix, meta.name)) continue;
            try subscriber.enqueue(.{ .shell = meta });
            if (subscriber.closed) break;
        }
        if (!subscriber.closed) {
            try subscriber.enqueue(.{ .snapshot_end = .{ .sub_id = subscriber.sub_id } });
        }
        if (!subscriber.closed) {
            for (journal_tail) |entry| {
                if (entry.cursor <= request.since) continue;
                if (!prefixMatches(subscriber.prefix, entry.died.name)) continue;
                try subscriber.enqueue(.{ .shell_died = entry.died });
                if (subscriber.closed) break;
            }
        }

        try self.subscribers.append(self.alloc, subscriber);
        return subscriber;
    }

    pub fn publishCreated(self: *Fanout, meta: ShellMeta) !void {
        try self.publish(.{ .shell_created = meta });
    }

    pub fn publishDied(self: *Fanout, died: ShellDied) !void {
        try self.publish(.{ .shell_died = died });
    }

    pub fn publishClientsChanged(self: *Fanout, changed: ShellClientsChanged) !void {
        try self.publish(.{ .shell_clients_changed = changed });
    }

    pub fn publishDetached(self: *Fanout, detached: ShellDetached) !void {
        try self.publish(.{ .shell_detached = detached });
    }

    pub fn remove(self: *Fanout, target: *Subscriber) void {
        for (self.subscribers.items, 0..) |subscriber, index| {
            if (subscriber == target) {
                _ = self.subscribers.orderedRemove(index);
                return;
            }
        }
    }

    fn publish(self: *Fanout, event: Event) !void {
        const event_name = eventName(event);
        for (self.subscribers.items) |subscriber| {
            if (!eventMatchesPrefix(subscriber.prefix, event_name)) continue;
            try subscriber.enqueue(event);
        }
    }
};

pub fn queueMaxFromEnv() usize {
    const raw = lib_posix.getenv("ZMX_WATCH_QUEUE_MAX") orelse return default_queue_max;
    const parsed = std.fmt.parseUnsigned(usize, raw, 10) catch return default_queue_max;
    return if (parsed == 0) default_queue_max else parsed;
}

pub fn encodeEvent(alloc: std.mem.Allocator, event: Event) ![]u8 {
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(alloc);

    try buf.append(alloc, '{');
    switch (event) {
        .snapshot_begin => |boundary| {
            try appendFieldString(alloc, &buf, "t", "snapshot_begin", true);
            try appendFieldString(alloc, &buf, "sub_id", boundary.sub_id, false);
        },
        .shell => |meta| {
            try appendShellEvent(alloc, &buf, "shell", meta);
        },
        .snapshot_end => |boundary| {
            try appendFieldString(alloc, &buf, "t", "snapshot_end", true);
            try appendFieldString(alloc, &buf, "sub_id", boundary.sub_id, false);
        },
        .shell_created => |meta| {
            try appendShellEvent(alloc, &buf, "shell_created", meta);
        },
        .shell_died => |died| {
            try appendFieldString(alloc, &buf, "t", "shell_died", true);
            try appendFieldString(alloc, &buf, "name", died.name, false);
            if (died.cursor) |cursor| {
                try appendFieldUnsigned(alloc, &buf, "cursor", cursor, false);
            }
            if (died.exit_code) |exit_code| {
                try appendFieldExitCode(alloc, &buf, "exit_code", exit_code, false);
            }
            if (died.ts) |ts| {
                try appendFieldSigned(alloc, &buf, "ts", ts, false);
            }
        },
        .shell_clients_changed => |changed| {
            try appendFieldString(alloc, &buf, "t", "shell_clients_changed", true);
            try appendFieldString(alloc, &buf, "name", changed.name, false);
            try appendFieldUnsigned(alloc, &buf, "clients", changed.clients, false);
        },
        .shell_detached => |detached| {
            try appendFieldString(alloc, &buf, "t", "shell_detached", true);
            try appendFieldString(alloc, &buf, "name", detached.name, false);
            if (detached.ts) |ts| {
                try appendFieldSigned(alloc, &buf, "ts", ts, false);
            }
        },
        .overflow => {
            try appendFieldString(alloc, &buf, "t", "overflow", true);
        },
    }
    try buf.append(alloc, '}');
    return try alloc.dupe(u8, buf.items);
}

fn appendShellEvent(
    alloc: std.mem.Allocator,
    buf: *std.ArrayList(u8),
    event_type: []const u8,
    meta: ShellMeta,
) !void {
    try appendFieldString(alloc, buf, "t", event_type, true);
    try appendFieldString(alloc, buf, "name", meta.name, false);
    try appendFieldSigned(alloc, buf, "pid", meta.pid, false);
    try appendFieldUnsigned(alloc, buf, "clients", meta.clients, false);
    try appendFieldSigned(alloc, buf, "created_at", meta.created_at, false);
    try appendFieldString(alloc, buf, "start_dir", meta.start_dir, false);
    try appendFieldString(alloc, buf, "cmd", meta.cmd, false);
}

fn appendFieldString(
    alloc: std.mem.Allocator,
    buf: *std.ArrayList(u8),
    key: []const u8,
    value: []const u8,
    first: bool,
) !void {
    if (!first) try buf.append(alloc, ',');
    try appendJsonString(buf, alloc, key);
    try buf.append(alloc, ':');
    try appendJsonString(buf, alloc, value);
}

fn appendFieldUnsigned(
    alloc: std.mem.Allocator,
    buf: *std.ArrayList(u8),
    key: []const u8,
    value: anytype,
    first: bool,
) !void {
    if (!first) try buf.append(alloc, ',');
    try appendJsonString(buf, alloc, key);
    try buf.append(alloc, ':');
    try buf.print(alloc, "{d}", .{value});
}

fn appendFieldSigned(
    alloc: std.mem.Allocator,
    buf: *std.ArrayList(u8),
    key: []const u8,
    value: anytype,
    first: bool,
) !void {
    if (!first) try buf.append(alloc, ',');
    try appendJsonString(buf, alloc, key);
    try buf.append(alloc, ':');
    try buf.print(alloc, "{d}", .{value});
}

fn appendFieldExitCode(
    alloc: std.mem.Allocator,
    buf: *std.ArrayList(u8),
    key: []const u8,
    value: ExitCode,
    first: bool,
) !void {
    if (!first) try buf.append(alloc, ',');
    try appendJsonString(buf, alloc, key);
    try buf.append(alloc, ':');
    try buf.append(alloc, '{');
    switch (value) {
        .code => |code| {
            try appendFieldString(alloc, buf, "kind", "code", true);
            try appendFieldSigned(alloc, buf, "value", code, false);
        },
        .signal => |signal| {
            try appendFieldString(alloc, buf, "kind", "signal", true);
            try appendFieldSigned(alloc, buf, "value", signal, false);
        },
    }
    try buf.append(alloc, '}');
}

fn appendJsonString(buf: *std.ArrayList(u8), alloc: std.mem.Allocator, value: []const u8) !void {
    try buf.append(alloc, '"');
    for (value) |ch| {
        switch (ch) {
            '"' => try buf.appendSlice(alloc, "\\\""),
            '\\' => try buf.appendSlice(alloc, "\\\\"),
            '\n' => try buf.appendSlice(alloc, "\\n"),
            '\r' => try buf.appendSlice(alloc, "\\r"),
            '\t' => try buf.appendSlice(alloc, "\\t"),
            0x08 => try buf.appendSlice(alloc, "\\b"),
            0x0c => try buf.appendSlice(alloc, "\\f"),
            else => {
                if (ch < 0x20) {
                    try buf.print(alloc, "\\u00{x:0>2}", .{ch});
                } else {
                    try buf.append(alloc, ch);
                }
            },
        }
    }
    try buf.append(alloc, '"');
}

fn prefixMatches(prefix: []const u8, name: []const u8) bool {
    if (prefix.len == 0) return true;
    return std.mem.startsWith(u8, name, prefix);
}

fn eventName(event: Event) []const u8 {
    return switch (event) {
        .snapshot_begin,
        .snapshot_end,
        .overflow,
        => "",
        .shell,
        .shell_created,
        => |meta| meta.name,
        .shell_died => |died| died.name,
        .shell_clients_changed => |changed| changed.name,
        .shell_detached => |detached| detached.name,
    };
}

fn eventMatchesPrefix(prefix: []const u8, name: []const u8) bool {
    return prefixMatches(prefix, name);
}

pub fn parseRequest(alloc: std.mem.Allocator, payload: []const u8) !Request {
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, payload, .{});
    defer parsed.deinit();

    if (parsed.value != .object) return error.InvalidFieldType;
    const root = parsed.value.object;
    const op = root.get("op") orelse return error.MissingOp;
    if (op != .string or !std.mem.eql(u8, op.string, "watch")) return error.InvalidOp;

    const prefix = root.get("prefix") orelse return error.MissingPrefix;
    if (prefix != .string) return error.InvalidPrefix;

    const subscriber = root.get("subscriber") orelse return error.MissingSubscriber;
    if (subscriber != .string) return error.InvalidSubscriber;

    return .{
        .prefix = try alloc.dupe(u8, prefix.string),
        .subscriber = try alloc.dupe(u8, subscriber.string),
        .since = if (root.get("since")) |since| try parseUnsignedField(u64, since) else 0,
    };
}

pub fn deinitRequest(alloc: std.mem.Allocator, request: Request) void {
    alloc.free(request.prefix);
    alloc.free(request.subscriber);
}

pub fn parsePublishRequest(alloc: std.mem.Allocator, payload: []const u8) !PublishRequest {
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, payload, .{});
    defer parsed.deinit();

    if (parsed.value != .object) return error.InvalidFieldType;
    const root = parsed.value.object;
    const op = root.get("op") orelse return error.MissingOp;
    if (op != .string or !std.mem.eql(u8, op.string, "publish")) return error.InvalidOp;

    const kind_value = root.get("t") orelse return error.MissingType;
    if (kind_value != .string) return error.InvalidType;
    const kind = kind_value.string;

    if (std.mem.eql(u8, kind, "shell_created")) {
        return .{
            .shell_created = try parseShellMeta(alloc, root),
        };
    }
    if (std.mem.eql(u8, kind, "shell_died")) {
        return .{
            .shell_died = try parseShellDied(alloc, root),
        };
    }
    if (std.mem.eql(u8, kind, "shell_clients_changed")) {
        const name = try dupeString(alloc, root, "name");
        errdefer alloc.free(name);
        return .{
            .shell_clients_changed = .{
                .name = name,
                .clients = try parseUnsignedField(u32, root.get("clients") orelse return error.MissingClients),
            },
        };
    }
    if (std.mem.eql(u8, kind, "shell_detached")) {
        const name = try dupeString(alloc, root, "name");
        errdefer alloc.free(name);
        return .{
            .shell_detached = .{
                .name = name,
                .ts = if (root.get("ts")) |ts| try parseSignedField(i64, ts) else null,
            },
        };
    }
    return error.InvalidType;
}

pub fn deinitPublishRequest(alloc: std.mem.Allocator, publish: PublishRequest) void {
    switch (publish) {
        .shell_created => |meta| deinitShellMeta(alloc, meta),
        .shell_died => |died| deinitShellDiedOwned(alloc, died),
        .shell_clients_changed => |changed| alloc.free(changed.name),
        .shell_detached => |detached| alloc.free(detached.name),
    }
}

pub fn encodeWatchRequest(alloc: std.mem.Allocator, request: Request) ![]u8 {
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(alloc);

    try buf.append(alloc, '{');
    try appendFieldString(alloc, &buf, "op", "watch", true);
    try appendFieldString(alloc, &buf, "prefix", request.prefix, false);
    try appendFieldString(alloc, &buf, "subscriber", request.subscriber, false);
    try appendFieldUnsigned(alloc, &buf, "since", request.since, false);
    try buf.append(alloc, '}');
    return try alloc.dupe(u8, buf.items);
}

pub fn encodePublishRequest(alloc: std.mem.Allocator, publish: PublishRequest) ![]u8 {
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(alloc);

    try buf.append(alloc, '{');
    try appendFieldString(alloc, &buf, "op", "publish", true);
    switch (publish) {
        .shell_created => |meta| {
            try appendFieldString(alloc, &buf, "t", "shell_created", false);
            try appendFieldString(alloc, &buf, "name", meta.name, false);
            try appendFieldSigned(alloc, &buf, "pid", meta.pid, false);
            try appendFieldUnsigned(alloc, &buf, "clients", meta.clients, false);
            try appendFieldSigned(alloc, &buf, "created_at", meta.created_at, false);
            try appendFieldString(alloc, &buf, "start_dir", meta.start_dir, false);
            try appendFieldString(alloc, &buf, "cmd", meta.cmd, false);
        },
        .shell_died => |died| {
            try appendFieldString(alloc, &buf, "t", "shell_died", false);
            try appendFieldString(alloc, &buf, "name", died.name, false);
            if (died.cursor) |cursor| {
                try appendFieldUnsigned(alloc, &buf, "cursor", cursor, false);
            }
            if (died.exit_code) |exit_code| {
                try appendFieldExitCode(alloc, &buf, "exit_code", exit_code, false);
            }
            if (died.ts) |ts| {
                try appendFieldSigned(alloc, &buf, "ts", ts, false);
            }
        },
        .shell_clients_changed => |changed| {
            try appendFieldString(alloc, &buf, "t", "shell_clients_changed", false);
            try appendFieldString(alloc, &buf, "name", changed.name, false);
            try appendFieldUnsigned(alloc, &buf, "clients", changed.clients, false);
        },
        .shell_detached => |detached| {
            try appendFieldString(alloc, &buf, "t", "shell_detached", false);
            try appendFieldString(alloc, &buf, "name", detached.name, false);
            if (detached.ts) |ts| {
                try appendFieldSigned(alloc, &buf, "ts", ts, false);
            }
        },
    }
    try buf.append(alloc, '}');
    return try alloc.dupe(u8, buf.items);
}

pub fn getHubSocketPath(alloc: std.mem.Allocator, socket_dir: []const u8) ![]u8 {
    return std.fs.path.join(alloc, &.{ socket_dir, hub_dir_name, hub_socket_name });
}

pub fn getDeathJournalPath(alloc: std.mem.Allocator, socket_dir: []const u8) ![]u8 {
    return std.fs.path.join(alloc, &.{ socket_dir, hub_dir_name, death_journal_file_name });
}

fn getDeathJournalCursorPath(alloc: std.mem.Allocator, socket_dir: []const u8) ![]u8 {
    return std.fs.path.join(alloc, &.{ socket_dir, hub_dir_name, death_journal_cursor_file_name });
}

fn getDeathJournalLockPath(alloc: std.mem.Allocator, socket_dir: []const u8) ![]u8 {
    return std.fs.path.join(alloc, &.{ socket_dir, hub_dir_name, death_journal_lock_name });
}

pub fn connectHub(alloc: std.mem.Allocator, socket_dir: []const u8) !i32 {
    const hub_path = try getHubSocketPath(alloc, socket_dir);
    defer alloc.free(hub_path);
    return socket.sessionConnect(hub_path);
}

pub fn sendFramedJson(fd: i32, payload: []const u8) !void {
    try ipc.send(fd, watch_tag, payload);
}

pub fn recvFramedJson(alloc: std.mem.Allocator, read_buf: *ipc.SocketBuffer, fd: i32) !?[]u8 {
    const n = read_buf.read(fd) catch |err| switch (err) {
        error.WouldBlock => return null,
        else => return err,
    };
    if (n == 0) return error.EndOfStream;

    while (read_buf.next()) |msg| {
        if (msg.header.tag != watch_tag) continue;
        return try alloc.dupe(u8, msg.payload);
    }
    return null;
}

pub fn loadSnapshotFromSocketDir(alloc: std.mem.Allocator, io: std.Io, socket_dir: []const u8) !std.ArrayList(ShellMeta) {
    var entries = try util.get_session_entries(alloc, io, socket_dir);
    defer {
        for (entries.items) |entry| entry.deinit(alloc);
        entries.deinit(alloc);
    }

    std.mem.sort(util.SessionEntry, entries.items, {}, util.SessionEntry.lessThan);

    var snapshot: std.ArrayList(ShellMeta) = .empty;
    errdefer {
        for (snapshot.items) |meta| deinitShellMeta(alloc, meta);
        snapshot.deinit(alloc);
    }

    for (entries.items, 0..) |entry, entry_index| {
        if (entry.is_error or entry.pid == null) continue;
        const meta = cloneShellMetaFromSessionEntry(alloc, entry) catch |err| {
            if (isFatalRecordError(err)) return err;
            logSkippedSnapshotEntry(entry_index, entry.name, err);
            continue;
        };
        errdefer deinitShellMeta(alloc, meta);
        try snapshot.append(alloc, meta);
    }

    return snapshot;
}

fn cloneShellMetaFromSessionEntry(alloc: std.mem.Allocator, entry: util.SessionEntry) !ShellMeta {
    const name = try alloc.dupe(u8, entry.name);
    errdefer alloc.free(name);

    const start_dir = if (entry.cwd) |cwd| try alloc.dupe(u8, cwd) else try alloc.dupe(u8, "");
    errdefer alloc.free(start_dir);

    const cmd = if (entry.cmd) |cmd| try alloc.dupe(u8, cmd) else try alloc.dupe(u8, "");
    errdefer alloc.free(cmd);

    return .{
        .name = name,
        .pid = entry.pid orelse return error.MissingPid,
        .clients = std.math.cast(u32, entry.clients_len orelse 0) orelse return error.InvalidNumber,
        .created_at = std.math.cast(i64, entry.created_at) orelse return error.InvalidNumber,
        .start_dir = start_dir,
        .cmd = cmd,
    };
}

pub fn deinitShellMeta(alloc: std.mem.Allocator, meta: ShellMeta) void {
    alloc.free(meta.name);
    alloc.free(meta.start_dir);
    alloc.free(meta.cmd);
}

fn parseShellMeta(alloc: std.mem.Allocator, root: std.json.ObjectMap) !ShellMeta {
    const name = try dupeString(alloc, root, "name");
    errdefer alloc.free(name);
    const pid = try parseSignedField(i32, root.get("pid") orelse return error.MissingPid);
    const clients = try parseUnsignedField(u32, root.get("clients") orelse return error.MissingClients);
    const created_at = try parseSignedField(i64, root.get("created_at") orelse return error.MissingCreatedAt);
    const start_dir = try dupeString(alloc, root, "start_dir");
    errdefer alloc.free(start_dir);
    const cmd = try dupeString(alloc, root, "cmd");
    errdefer alloc.free(cmd);

    return .{
        .name = name,
        .pid = pid,
        .clients = clients,
        .created_at = created_at,
        .start_dir = start_dir,
        .cmd = cmd,
    };
}

fn parseShellDied(alloc: std.mem.Allocator, root: std.json.ObjectMap) !ShellDied {
    const name = try dupeString(alloc, root, "name");
    errdefer alloc.free(name);

    return .{
        .name = name,
        .exit_code = if (root.get("exit_code")) |value| try parseExitCode(value) else null,
        .cursor = if (root.get("cursor")) |value| try parseUnsignedField(u64, value) else null,
        .ts = if (root.get("ts")) |value| try parseSignedField(i64, value) else null,
    };
}

fn parseExitCode(value: std.json.Value) !ExitCode {
    return switch (value) {
        // Backward-compatible decode for pre-journal watch payloads that carried
        // normal process exits as a bare integer.
        .integer => |integer| .{ .code = std.math.cast(i32, integer) orelse return error.InvalidNumber },
        .object => |object| {
            const kind_value = object.get("kind") orelse return error.MissingField;
            if (kind_value != .string) return error.InvalidFieldType;
            const value_int = try parseSignedField(i32, object.get("value") orelse return error.MissingField);
            if (std.mem.eql(u8, kind_value.string, "code")) return .{ .code = value_int };
            if (std.mem.eql(u8, kind_value.string, "signal")) return .{ .signal = value_int };
            return error.InvalidFieldType;
        },
        else => error.InvalidFieldType,
    };
}

fn dupeString(alloc: std.mem.Allocator, obj: std.json.ObjectMap, key: []const u8) ![]u8 {
    const value = obj.get(key) orelse return error.MissingField;
    if (value != .string) return error.InvalidFieldType;
    return alloc.dupe(u8, value.string);
}

fn parseUnsignedField(comptime T: type, value: std.json.Value) !T {
    return switch (value) {
        .integer => |i| std.math.cast(T, i) orelse error.InvalidNumber,
        else => error.InvalidFieldType,
    };
}

fn parseSignedField(comptime T: type, value: std.json.Value) !T {
    return switch (value) {
        .integer => |i| std.math.cast(T, i) orelse error.InvalidNumber,
        else => error.InvalidFieldType,
    };
}

pub fn connectAndSubscribe(alloc: std.mem.Allocator, io: std.Io, socket_dir: []const u8, request: Request) !i32 {
    try ensureHubRunning(alloc, io, socket_dir);
    const fd = try connectHub(alloc, socket_dir);
    errdefer lib_posix.close(fd);

    const payload = try encodeWatchRequest(alloc, request);
    defer alloc.free(payload);
    try sendFramedJson(fd, payload);
    return fd;
}

pub fn publishBestEffort(alloc: std.mem.Allocator, io: std.Io, socket_dir: []const u8, publish: PublishRequest) void {
    const journaled = journalPublishRequest(alloc, io, socket_dir, publish) catch |err| {
        std.log.err("watch death journal append failed err={s}", .{@errorName(err)});
        return;
    };
    defer if (journaled.owns) deinitPublishRequest(alloc, journaled.publish);

    const payload = encodePublishRequest(alloc, journaled.publish) catch return;
    defer alloc.free(payload);

    const fd = connectHub(alloc, socket_dir) catch |err| {
        switch (err) {
            else => {},
        }
        return;
    };
    defer lib_posix.close(fd);

    sendFramedJson(fd, payload) catch {};
}

const JournaledPublish = struct {
    publish: PublishRequest,
    owns: bool,
};

fn journalPublishRequest(alloc: std.mem.Allocator, io: std.Io, socket_dir: []const u8, publish: PublishRequest) !JournaledPublish {
    return switch (publish) {
        .shell_died => |died| .{
            .publish = .{ .shell_died = try appendDeathToJournal(alloc, io, socket_dir, died) },
            .owns = true,
        },
        else => .{ .publish = publish, .owns = false },
    };
}

pub fn appendDeathToJournal(alloc: std.mem.Allocator, io: std.Io, socket_dir: []const u8, died: ShellDied) !ShellDied {
    const hub_dir = try std.fs.path.join(alloc, &.{ socket_dir, hub_dir_name });
    defer alloc.free(hub_dir);
    std.Io.Dir.createDirPath(.cwd(), io, hub_dir) catch |err| switch (err) {
        error.PathAlreadyExists => {},
        else => return err,
    };

    const lock_path = try getDeathJournalLockPath(alloc, socket_dir);
    defer alloc.free(lock_path);
    const lock_fd = try lib_posix.open(lock_path, .{ .ACCMODE = .RDWR, .CREAT = true, .CLOEXEC = true }, 0o600);
    defer lib_posix.close(lock_fd);
    try lib_posix.flock(lock_fd, lib_posix.LOCK.EX);
    defer lib_posix.flock(lock_fd, lib_posix.LOCK.UN) catch {};

    const journal_path = try getDeathJournalPath(alloc, socket_dir);
    defer alloc.free(journal_path);

    const cursor_path = try getDeathJournalCursorPath(alloc, socket_dir);
    defer alloc.free(cursor_path);
    const next_cursor = try nextDeathCursor(alloc, io, journal_path, cursor_path);

    const journaled = try cloneShellDied(alloc, died, next_cursor, died.ts orelse milliTimestamp(io));
    errdefer deinitShellDiedOwned(alloc, journaled);

    const line = try encodeDeathJournalLine(alloc, .{
        .cursor = next_cursor,
        .died = journaled,
    });
    defer alloc.free(line);

    const journal_fd = try lib_posix.open(journal_path, .{ .ACCMODE = .RDWR, .CREAT = true, .CLOEXEC = true }, 0o600);
    defer lib_posix.close(journal_fd);

    const journal_file = std.Io.File{ .handle = journal_fd, .flags = .{ .nonblocking = false } };
    const stat = try journal_file.stat(io);
    if (stat.size > 0) {
        var last: [1]u8 = undefined;
        const read_n = try lib_posix.pread(journal_fd, &last, @intCast(stat.size - 1));
        _ = try lib_posix.seekToEnd(journal_fd);
        if (read_n == 1 and last[0] != '\n') try writeAllFd(journal_fd, "\n");
    } else {
        _ = try lib_posix.seekToEnd(journal_fd);
    }
    try writeAllFd(journal_fd, line);
    try writeAllFd(journal_fd, "\n");
    try writeDeathCursorFile(alloc, io, cursor_path, next_cursor);
    return journaled;
}

fn milliTimestamp(io: std.Io) i64 {
    return @intCast(std.Io.Timestamp.now(io, .real).toMilliseconds());
}

fn nextDeathCursor(alloc: std.mem.Allocator, io: std.Io, journal_path: []const u8, cursor_path: []const u8) !u64 {
    const last_cursor = readDeathCursorFile(alloc, io, cursor_path) catch |err| switch (err) {
        error.FileNotFound, error.InvalidDeathJournalCursor => try bootstrapLastDeathCursor(alloc, io, journal_path),
        else => return err,
    };
    if (last_cursor == std.math.maxInt(u64)) return error.DeathJournalCursorExhausted;
    return last_cursor + 1;
}

fn readDeathCursorFile(alloc: std.mem.Allocator, io: std.Io, cursor_path: []const u8) !u64 {
    const bytes = try std.Io.Dir.readFileAlloc(.cwd(), io, cursor_path, alloc, .limited(128));
    defer alloc.free(bytes);
    const trimmed = std.mem.trim(u8, bytes, " \t\r\n");
    if (trimmed.len == 0) return error.InvalidDeathJournalCursor;
    return std.fmt.parseInt(u64, trimmed, 10) catch error.InvalidDeathJournalCursor;
}

fn bootstrapLastDeathCursor(alloc: std.mem.Allocator, io: std.Io, journal_path: []const u8) !u64 {
    const existing = std.Io.Dir.readFileAlloc(.cwd(), io, journal_path, alloc, .limited(16 * 1024 * 1024)) catch |err| switch (err) {
        error.FileNotFound => return 0,
        else => return err,
    };
    defer alloc.free(existing);

    var last_cursor: u64 = 0;
    var lines = std.mem.splitScalar(u8, existing, '\n');
    var line_index: usize = 0;
    while (lines.next()) |line| {
        line_index += 1;
        if (line.len == 0) continue;
        var parsed = parseDeathJournalLine(alloc, line) catch |err| {
            if (isFatalRecordError(err)) return err;
            logSkippedDeathJournalLine(line_index, line, err);
            continue;
        };
        defer parsed.deinit();
        defer deinitDeathJournalEntry(alloc, parsed.value);
        if (parsed.value.cursor > last_cursor) last_cursor = parsed.value.cursor;
    }
    return last_cursor;
}

fn writeDeathCursorFile(alloc: std.mem.Allocator, io: std.Io, cursor_path: []const u8, cursor: u64) !void {
    const tmp_path = try std.fmt.allocPrint(alloc, "{s}.tmp.{d}", .{ cursor_path, lib_posix.getpid() });
    defer alloc.free(tmp_path);
    errdefer std.Io.Dir.deleteFileAbsolute(io, tmp_path) catch {};

    {
        const file = try std.Io.Dir.createFileAbsolute(io, tmp_path, .{
            .truncate = true,
            .permissions = std.Io.File.Permissions.fromMode(0o600),
        });
        defer file.close(io);
        const text = try std.fmt.allocPrint(alloc, "{d}\n", .{cursor});
        defer alloc.free(text);
        var buf: [64]u8 = undefined;
        var w = std.Io.File.writer(file, io, &buf);
        try w.interface.writeAll(text);
        try w.interface.flush();
    }

    try std.Io.Dir.renameAbsolute(tmp_path, cursor_path, io);
}

fn writeAllFd(fd: posix.fd_t, bytes: []const u8) !void {
    var index: usize = 0;
    while (index < bytes.len) {
        const written = try lib_posix.write(fd, bytes[index..]);
        if (written == 0) return error.WriteFailed;
        index += written;
    }
}

fn cloneShellDied(alloc: std.mem.Allocator, died: ShellDied, cursor: u64, ts: i64) !ShellDied {
    return .{
        .name = try alloc.dupe(u8, died.name),
        .exit_code = died.exit_code,
        .cursor = cursor,
        .ts = ts,
    };
}

pub fn deinitShellDiedOwned(alloc: std.mem.Allocator, died: ShellDied) void {
    alloc.free(died.name);
}

fn encodeDeathJournalLine(alloc: std.mem.Allocator, entry: DeathJournalEntry) ![]u8 {
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(alloc);
    try buf.print(alloc, "{{\"cursor\":{d},\"event\":", .{entry.cursor});
    const event = try encodeEvent(alloc, .{ .shell_died = entry.died });
    defer alloc.free(event);
    try buf.appendSlice(alloc, event);
    try buf.append(alloc, '}');
    return try alloc.dupe(u8, buf.items);
}

const ParsedDeathJournalEntry = struct {
    arena: std.json.Parsed(std.json.Value),
    value: DeathJournalEntry,

    fn deinit(self: *ParsedDeathJournalEntry) void {
        self.arena.deinit();
    }
};

fn parseDeathJournalLine(alloc: std.mem.Allocator, line: []const u8) !ParsedDeathJournalEntry {
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, line, .{});
    errdefer parsed.deinit();

    if (parsed.value != .object) return error.InvalidDeathJournalEntry;
    const root = parsed.value.object;
    const cursor = try parseUnsignedField(u64, root.get("cursor") orelse return error.MissingCursor);
    const event = root.get("event") orelse return error.MissingEvent;
    if (event != .object) return error.InvalidDeathJournalEntry;
    const died = try parseShellDied(alloc, event.object);
    errdefer deinitShellDiedOwned(alloc, died);
    return .{
        .arena = parsed,
        .value = .{
            .cursor = cursor,
            .died = died,
        },
    };
}

fn deathJournalLineCursor(line: []const u8) !?u64 {
    const prefix = "{\"cursor\":";
    if (!std.mem.startsWith(u8, line, prefix)) return null;
    var index: usize = prefix.len;
    var cursor: u64 = 0;
    var saw_digit = false;
    while (index < line.len) : (index += 1) {
        const byte = line[index];
        if (byte == ',') break;
        if (byte < '0' or byte > '9') return error.InvalidDeathJournalEntry;
        saw_digit = true;
        cursor = try std.math.mul(u64, cursor, 10);
        cursor = try std.math.add(u64, cursor, byte - '0');
    }
    if (!saw_digit or index >= line.len or line[index] != ',') return error.InvalidDeathJournalEntry;
    return cursor;
}

fn isFatalRecordError(err: anyerror) bool {
    return err == error.OutOfMemory;
}

fn recordExcerpt(bytes: []const u8) []const u8 {
    return bytes[0..@min(bytes.len, 256)];
}

fn logSkippedDeathJournalLine(line_index: usize, line: []const u8, err: anyerror) void {
    std.log.warn(
        "watch death journal skipped malformed line index={d} err={s} excerpt=\"{s}\"",
        .{ line_index, @errorName(err), recordExcerpt(line) },
    );
}

fn logSkippedSnapshotEntry(entry_index: usize, name: []const u8, err: anyerror) void {
    std.log.warn(
        "watch snapshot skipped malformed shell index={d} name=\"{s}\" err={s}",
        .{ entry_index, recordExcerpt(name), @errorName(err) },
    );
}

fn closeConnectionAfterHubPayloadError(context: []const u8, err: anyerror) !bool {
    if (isFatalRecordError(err)) return err;
    std.log.warn("watch hub dropping malformed {s} payload err={s}", .{ context, @errorName(err) });
    return true;
}

pub fn loadDeathJournalSince(alloc: std.mem.Allocator, io: std.Io, socket_dir: []const u8, since: u64) !std.ArrayList(DeathJournalEntry) {
    const journal_path = try getDeathJournalPath(alloc, socket_dir);
    defer alloc.free(journal_path);
    const bytes = std.Io.Dir.readFileAlloc(.cwd(), io, journal_path, alloc, .limited(16 * 1024 * 1024)) catch |err| switch (err) {
        error.FileNotFound => try alloc.dupe(u8, ""),
        else => return err,
    };
    defer alloc.free(bytes);

    var entries: std.ArrayList(DeathJournalEntry) = .empty;
    errdefer deinitDeathJournalEntries(alloc, &entries);

    var lines = std.mem.splitScalar(u8, bytes, '\n');
    var line_index: usize = 0;
    while (lines.next()) |line| {
        line_index += 1;
        if (line.len == 0) continue;
        const prescan_cursor = deathJournalLineCursor(line) catch |err| {
            if (isFatalRecordError(err)) return err;
            logSkippedDeathJournalLine(line_index, line, err);
            continue;
        };
        if (prescan_cursor) |cursor| {
            if (cursor <= since) continue;
        }
        var parsed = parseDeathJournalLine(alloc, line) catch |err| {
            if (isFatalRecordError(err)) return err;
            logSkippedDeathJournalLine(line_index, line, err);
            continue;
        };
        errdefer parsed.deinit();
        try entries.append(alloc, parsed.value);
        parsed.value = .{ .cursor = 0, .died = .{ .name = "" } };
        parsed.deinit();
    }
    return entries;
}

pub fn loadDeathJournal(alloc: std.mem.Allocator, io: std.Io, socket_dir: []const u8) !std.ArrayList(DeathJournalEntry) {
    return loadDeathJournalSince(alloc, io, socket_dir, 0);
}

pub fn deinitDeathJournalEntries(alloc: std.mem.Allocator, entries: *std.ArrayList(DeathJournalEntry)) void {
    for (entries.items) |entry| deinitDeathJournalEntry(alloc, entry);
    entries.deinit(alloc);
}

fn deinitDeathJournalEntry(alloc: std.mem.Allocator, entry: DeathJournalEntry) void {
    deinitShellDiedOwned(alloc, entry.died);
}

pub fn ensureHubRunning(alloc: std.mem.Allocator, io: std.Io, socket_dir: []const u8) !void {
    const hub_dir = try std.fs.path.join(alloc, &.{ socket_dir, hub_dir_name });
    defer alloc.free(hub_dir);
    std.Io.Dir.createDirPath(.cwd(), io, hub_dir) catch |err| switch (err) {
        error.PathAlreadyExists => {},
        else => return err,
    };

    if (connectHub(alloc, socket_dir)) |fd| {
        lib_posix.close(fd);
        return;
    } else |err| {
        if (err == error.FileNotFound) {
            // hub not present
        } else {
            cleanupHubSocket(alloc, io, socket_dir);
        }
    }

    const hub_path = try getHubSocketPath(alloc, socket_dir);
    defer alloc.free(hub_path);

    const pid = try lib_posix.fork();
    if (pid == 0) {
        ignoreSigpipe();
        const child_alloc = std.heap.c_allocator;
        const child_hub_path = child_alloc.dupe(u8, hub_path) catch lib_posix.exit(1);
        defer child_alloc.free(child_hub_path);

        const server_fd = socket.createSocket(child_hub_path) catch |err| switch (err) {
            error.PathAlreadyExists => lib_posix.exit(0),
            else => lib_posix.exit(1),
        };
        var threaded = std.Io.Threaded.init(child_alloc, .{ .environ = std.process.Environ.empty });
        defer threaded.deinit();
        defer std.Io.Dir.deleteFileAbsolute(threaded.io(), child_hub_path) catch {};
        defer lib_posix.close(server_fd);

        hubLoop(child_alloc, threaded.io(), socket_dir, server_fd) catch |loop_err| {
            std.log.err("watch hub exited err={s}", .{@errorName(loop_err)});
        };
        lib_posix.exit(0);
    }

    std.Io.sleep(io, std.Io.Duration.fromMilliseconds(50), .real) catch {};
}

fn cleanupHubSocket(alloc: std.mem.Allocator, io: std.Io, socket_dir: []const u8) void {
    const hub_path = getHubSocketPath(alloc, socket_dir) catch return;
    defer alloc.free(hub_path);
    std.Io.Dir.deleteFileAbsolute(io, hub_path) catch {};
}

fn ignoreSigpipe() void {
    const act: posix.Sigaction = .{
        .handler = .{ .handler = posix.SIG.IGN },
        .mask = posix.sigemptyset(),
        .flags = 0,
    };
    posix.sigaction(posix.SIG.PIPE, &act, null);
}

const Connection = struct {
    alloc: std.mem.Allocator,
    fd: i32,
    read_buf: ipc.SocketBuffer,
    write_buf: std.ArrayList(u8),
    subscriber: ?*Subscriber = null,
    close_after_flush: bool = false,

    fn init(alloc: std.mem.Allocator, fd: i32) !Connection {
        return .{
            .alloc = alloc,
            .fd = fd,
            .read_buf = try ipc.SocketBuffer.init(alloc),
            .write_buf = .empty,
        };
    }

    fn deinit(self: *Connection) void {
        self.read_buf.deinit();
        self.write_buf.deinit(self.alloc);
        lib_posix.close(self.fd);
    }

    fn wantsWrite(self: *Connection) bool {
        if (self.write_buf.items.len > 0) return true;
        return if (self.subscriber) |subscriber|
            subscriber.messages.items.len > 0
        else
            false;
    }
};

fn hubLoop(alloc: std.mem.Allocator, io: std.Io, socket_dir: []const u8, server_fd: i32) !void {
    var fanout = Fanout.init(alloc);
    defer fanout.deinit();

    var connections: std.ArrayList(*Connection) = .empty;
    defer {
        for (connections.items) |conn| {
            if (conn.subscriber) |subscriber| {
                fanout.remove(subscriber);
                subscriber.deinit();
                alloc.destroy(subscriber);
            }
            conn.deinit();
            alloc.destroy(conn);
        }
        connections.deinit(alloc);
    }

    while (true) {
        var poll_fds: std.ArrayList(posix.pollfd) = .empty;
        defer poll_fds.deinit(alloc);

        try poll_fds.append(alloc, .{
            .fd = server_fd,
            .events = posix.POLL.IN,
            .revents = 0,
        });

        for (connections.items) |conn| {
            var events: i16 = posix.POLL.IN;
            if (conn.wantsWrite()) events |= posix.POLL.OUT;
            try poll_fds.append(alloc, .{
                .fd = conn.fd,
                .events = events,
                .revents = 0,
            });
        }

        _ = try posix.poll(poll_fds.items, -1);

        if (poll_fds.items[0].revents & posix.POLL.IN != 0) {
            const client_fd = try lib_posix.accept(server_fd, null, null, posix.SOCK.NONBLOCK | posix.SOCK.CLOEXEC);
            const conn = try alloc.create(Connection);
            conn.* = try Connection.init(alloc, client_fd);
            try connections.append(alloc, conn);
        }

        var index: usize = connections.items.len;
        while (index > 0) {
            index -= 1;
            const conn = connections.items[index];
            const revents = poll_fds.items[index + 1].revents;

            if (revents & posix.POLL.IN != 0) {
                const should_close = try handleConnectionRead(alloc, io, &fanout, socket_dir, conn);
                if (should_close) {
                    closeConnection(alloc, &fanout, &connections, index);
                    continue;
                }
            }

            if (index >= connections.items.len or connections.items[index] != conn) continue;

            if (revents & posix.POLL.OUT != 0) {
                const should_close = try flushConnection(alloc, conn);
                if (should_close) {
                    closeConnection(alloc, &fanout, &connections, index);
                    continue;
                }
            }

            if (index >= connections.items.len or connections.items[index] != conn) continue;

            if (revents & (posix.POLL.HUP | posix.POLL.ERR | posix.POLL.NVAL) != 0) {
                closeConnection(alloc, &fanout, &connections, index);
            }
        }
    }
}

fn handleConnectionRead(
    alloc: std.mem.Allocator,
    io: std.Io,
    fanout: *Fanout,
    socket_dir: []const u8,
    conn: *Connection,
) !bool {
    const n = conn.read_buf.read(conn.fd) catch |err| switch (err) {
        error.WouldBlock => return false,
        else => return true,
    };
    if (n == 0) return true;

    while (conn.read_buf.next()) |msg| {
        if (msg.header.tag != watch_tag) continue;
        if (conn.subscriber != null) return true;

        const parsed = std.json.parseFromSlice(std.json.Value, alloc, msg.payload, .{}) catch |err| {
            return closeConnectionAfterHubPayloadError("watch", err);
        };
        defer parsed.deinit();

        if (parsed.value != .object) return true;
        const op_value = parsed.value.object.get("op") orelse return true;
        if (op_value != .string) return true;

        if (std.mem.eql(u8, op_value.string, "watch")) {
            var snapshot = try loadSnapshotFromSocketDir(alloc, io, socket_dir);
            defer {
                for (snapshot.items) |meta| deinitShellMeta(alloc, meta);
                snapshot.deinit(alloc);
            }

            const request = parseRequest(alloc, msg.payload) catch |err| {
                return closeConnectionAfterHubPayloadError("watch request", err);
            };
            defer deinitRequest(alloc, request);
            var journal_tail = try loadDeathJournalSince(alloc, io, socket_dir, request.since);
            defer deinitDeathJournalEntries(alloc, &journal_tail);
            conn.subscriber = try fanout.subscribe(request, snapshot.items, journal_tail.items);
            conn.close_after_flush = conn.subscriber.?.closed;
            continue;
        }

        if (std.mem.eql(u8, op_value.string, "publish")) {
            const publish = parsePublishRequest(alloc, msg.payload) catch |err| {
                return closeConnectionAfterHubPayloadError("publish request", err);
            };
            defer deinitPublishRequest(alloc, publish);
            switch (publish) {
                .shell_created => |meta| try fanout.publishCreated(meta),
                .shell_died => |died| {
                    if (died.cursor == null) {
                        const journaled = appendDeathToJournal(alloc, io, socket_dir, died) catch |err| {
                            return closeConnectionAfterHubPayloadError("publish journal", err);
                        };
                        defer deinitShellDiedOwned(alloc, journaled);
                        try fanout.publishDied(journaled);
                    } else {
                        try fanout.publishDied(died);
                    }
                },
                .shell_clients_changed => |changed| try fanout.publishClientsChanged(changed),
                .shell_detached => |detached| try fanout.publishDetached(detached),
            }
            conn.close_after_flush = true;
            continue;
        }

        return true;
    }

    return false;
}

fn flushConnection(alloc: std.mem.Allocator, conn: *Connection) !bool {
    if (conn.write_buf.items.len == 0) {
        if (conn.subscriber) |subscriber| {
            if (subscriber.next_message_index < subscriber.messages.items.len) {
                const payload = subscriber.messages.items[subscriber.next_message_index];
                defer alloc.free(payload);
                try ipc.appendMessage(alloc, &conn.write_buf, watch_tag, payload);
                subscriber.next_message_index += 1;
                if (subscriber.next_message_index == subscriber.messages.items.len) {
                    subscriber.messages.clearRetainingCapacity();
                    subscriber.next_message_index = 0;
                }
                if (subscriber.closed and subscriber.messages.items.len == 0) {
                    conn.close_after_flush = true;
                }
            } else if (subscriber.closed) {
                conn.close_after_flush = true;
            }
        }
    }

    if (conn.write_buf.items.len == 0) {
        return conn.close_after_flush;
    }

    const n = lib_posix.write(conn.fd, conn.write_buf.items) catch |err| switch (err) {
        error.WouldBlock => return false,
        else => return true,
    };
    if (n > 0) {
        try conn.write_buf.replaceRange(alloc, 0, n, &.{});
    }

    if (conn.write_buf.items.len == 0 and conn.close_after_flush) return true;
    return false;
}

fn closeConnection(
    alloc: std.mem.Allocator,
    fanout: *Fanout,
    connections: *std.ArrayList(*Connection),
    index: usize,
) void {
    const conn = connections.items[index];
    if (conn.subscriber) |subscriber| {
        fanout.remove(subscriber);
        subscriber.deinit();
        alloc.destroy(subscriber);
    }
    conn.deinit();
    alloc.destroy(conn);
    _ = connections.orderedRemove(index);
}
