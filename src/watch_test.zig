const std = @import("std");
const watch = @import("watch.zig");

const c = @cImport({
    @cInclude("stdlib.h");
});

fn setQueueMaxEnv(value: ?[]const u8) !void {
    if (value) |v| {
        const value_z = try std.testing.allocator.dupeZ(u8, v);
        defer std.testing.allocator.free(value_z);
        try std.testing.expectEqual(@as(c_int, 0), c.setenv("ZMX_WATCH_QUEUE_MAX", value_z.ptr, 1));
        return;
    }
    try std.testing.expectEqual(@as(c_int, 0), c.unsetenv("ZMX_WATCH_QUEUE_MAX"));
}

fn shell(
    name: []const u8,
    pid: i32,
    clients: u32,
    created_at: i64,
    start_dir: []const u8,
    cmd: []const u8,
) watch.ShellMeta {
    return .{
        .name = name,
        .pid = pid,
        .clients = clients,
        .created_at = created_at,
        .start_dir = start_dir,
        .cmd = cmd,
    };
}

fn parseEvent(json: []const u8) !std.json.Parsed(std.json.Value) {
    return std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});
}

fn freeMessages(messages: *std.ArrayList([]u8)) void {
    for (messages.items) |msg| std.testing.allocator.free(msg);
    messages.deinit(std.testing.allocator);
}

test "watch snapshot emits begin shells end with shared sub_id" {
    var fanout = watch.Fanout.init(std.testing.allocator);
    defer fanout.deinit();

    const snapshot = [_]watch.ShellMeta{
        shell("sox-0", 101, 1, 1776361000, "/tmp/a", "bash"),
        shell("other-0", 202, 0, 1776361001, "/tmp/b", "fish"),
    };

    var subscriber = try fanout.subscribe(.{
        .prefix = "sox-",
        .subscriber = "test-subscriber",
    }, &snapshot, &.{});

    var messages = try subscriber.drainOwnedMessages(std.testing.allocator);
    defer {
        for (messages.items) |msg| std.testing.allocator.free(msg);
        messages.deinit(std.testing.allocator);
    }

    try std.testing.expectEqual(@as(usize, 3), messages.items.len);

    const begin = try parseEvent(messages.items[0]);
    defer begin.deinit();
    const shell_event = try parseEvent(messages.items[1]);
    defer shell_event.deinit();
    const end = try parseEvent(messages.items[2]);
    defer end.deinit();

    try std.testing.expectEqualStrings("snapshot_begin", begin.value.object.get("t").?.string);
    try std.testing.expectEqualStrings("sox-0", shell_event.value.object.get("name").?.string);
    try std.testing.expectEqualStrings("snapshot_end", end.value.object.get("t").?.string);
    try std.testing.expectEqualStrings(
        begin.value.object.get("sub_id").?.string,
        end.value.object.get("sub_id").?.string,
    );
}

test "watch prefix filter applies to snapshot and delta phases" {
    var fanout = watch.Fanout.init(std.testing.allocator);
    defer fanout.deinit();

    const snapshot = [_]watch.ShellMeta{
        shell("sox-0", 101, 1, 1776361000, "/tmp/a", "bash"),
        shell("dev-0", 202, 0, 1776361001, "/tmp/b", "fish"),
    };

    var filtered = try fanout.subscribe(.{
        .prefix = "sox-",
        .subscriber = "filtered",
    }, &snapshot, &.{});

    var all = try fanout.subscribe(.{
        .prefix = "",
        .subscriber = "all",
    }, &snapshot, &.{});

    {
        var filtered_messages = try filtered.drainOwnedMessages(std.testing.allocator);
        defer freeMessages(&filtered_messages);

        var all_messages = try all.drainOwnedMessages(std.testing.allocator);
        defer freeMessages(&all_messages);

        try std.testing.expectEqual(@as(usize, 3), filtered_messages.items.len);
        try std.testing.expectEqual(@as(usize, 4), all_messages.items.len);
    }

    try fanout.publishCreated(shell("dev-1", 303, 0, 1776361002, "/tmp/c", "zsh"));
    try fanout.publishCreated(shell("sox-1", 404, 0, 1776361003, "/tmp/d", "bash -lc 'echo hi'"));
    try fanout.publishDetached(.{ .name = "dev-1", .ts = 1776361004 });
    try fanout.publishDetached(.{ .name = "sox-1", .ts = 1776361005 });

    {
        var filtered_messages = try filtered.drainOwnedMessages(std.testing.allocator);
        defer freeMessages(&filtered_messages);

        var all_messages = try all.drainOwnedMessages(std.testing.allocator);
        defer freeMessages(&all_messages);

        try std.testing.expectEqual(@as(usize, 2), filtered_messages.items.len);
        try std.testing.expectEqual(@as(usize, 4), all_messages.items.len);

        const filtered_detached = try parseEvent(filtered_messages.items[1]);
        defer filtered_detached.deinit();
        try std.testing.expectEqualStrings("shell_detached", filtered_detached.value.object.get("t").?.string);
        try std.testing.expectEqualStrings("sox-1", filtered_detached.value.object.get("name").?.string);
    }
}

test "watch delta events include created died and clients changed payloads" {
    var fanout = watch.Fanout.init(std.testing.allocator);
    defer fanout.deinit();

    var subscriber = try fanout.subscribe(.{
        .prefix = "",
        .subscriber = "delta-test",
    }, &.{}, &.{});
    {
        var initial = try subscriber.drainOwnedMessages(std.testing.allocator);
        defer freeMessages(&initial);
    }

    try fanout.publishCreated(shell("sox-3", 9876, 0, 1776451399, "/home/ae", "bash -lc 'echo hi'"));
    try fanout.publishClientsChanged(.{ .name = "sox-3", .clients = 1 });
    try fanout.publishDied(.{ .name = "sox-3", .exit_code = .{ .code = 0 } });

    var messages = try subscriber.drainOwnedMessages(std.testing.allocator);
    defer {
        for (messages.items) |msg| std.testing.allocator.free(msg);
        messages.deinit(std.testing.allocator);
    }

    try std.testing.expectEqual(@as(usize, 3), messages.items.len);

    const created = try parseEvent(messages.items[0]);
    defer created.deinit();
    try std.testing.expectEqualStrings("shell_created", created.value.object.get("t").?.string);
    try std.testing.expectEqualStrings("sox-3", created.value.object.get("name").?.string);
    try std.testing.expectEqual(@as(i64, 9876), created.value.object.get("pid").?.integer);
    try std.testing.expectEqual(@as(i64, 1776451399), created.value.object.get("created_at").?.integer);
    try std.testing.expectEqualStrings("/home/ae", created.value.object.get("start_dir").?.string);
    try std.testing.expectEqualStrings("bash -lc 'echo hi'", created.value.object.get("cmd").?.string);

    const changed = try parseEvent(messages.items[1]);
    defer changed.deinit();
    try std.testing.expectEqualStrings("shell_clients_changed", changed.value.object.get("t").?.string);
    try std.testing.expectEqual(@as(i64, 1), changed.value.object.get("clients").?.integer);

    const died = try parseEvent(messages.items[2]);
    defer died.deinit();
    try std.testing.expectEqualStrings("shell_died", died.value.object.get("t").?.string);
    const exit_code = died.value.object.get("exit_code").?.object;
    try std.testing.expectEqualStrings("code", exit_code.get("kind").?.string);
    try std.testing.expectEqual(@as(i64, 0), exit_code.get("value").?.integer);
}

test "watch death journal replays entries after snapshot by cursor" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const socket_dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(socket_dir);

    const io = std.testing.io;

    const journaled = try watch.appendDeathToJournal(std.testing.allocator, io, socket_dir, .{
        .name = "sox-9",
        .exit_code = .{ .signal = 15 },
        .ts = 1234,
    });
    defer watch.deinitShellDiedOwned(std.testing.allocator, journaled);
    const journaled_2 = try watch.appendDeathToJournal(std.testing.allocator, io, socket_dir, .{
        .name = "sox-10",
        .exit_code = .{ .code = 0 },
        .ts = 1235,
    });
    defer watch.deinitShellDiedOwned(std.testing.allocator, journaled_2);

    var entries = try watch.loadDeathJournal(std.testing.allocator, io, socket_dir);
    defer watch.deinitDeathJournalEntries(std.testing.allocator, &entries);
    try std.testing.expectEqual(@as(usize, 2), entries.items.len);
    try std.testing.expectEqual(@as(u64, 1), entries.items[0].cursor);
    try std.testing.expectEqual(@as(u64, 2), entries.items[1].cursor);
    const cursor_path = try std.fs.path.join(std.testing.allocator, &.{ socket_dir, "watch", "deaths.cursor" });
    defer std.testing.allocator.free(cursor_path);
    const cursor_text = try std.Io.Dir.readFileAlloc(.cwd(), std.testing.io, cursor_path, std.testing.allocator, .limited(128));
    defer std.testing.allocator.free(cursor_text);
    try std.testing.expectEqualStrings("2\n", cursor_text);

    var fanout = watch.Fanout.init(std.testing.allocator);
    defer fanout.deinit();
    var subscriber = try fanout.subscribe(.{
        .prefix = "sox-",
        .subscriber = "journal-test",
        .since = 0,
    }, &.{}, entries.items);

    var messages = try subscriber.drainOwnedMessages(std.testing.allocator);
    defer freeMessages(&messages);
    try std.testing.expectEqual(@as(usize, 4), messages.items.len);

    const replayed = try parseEvent(messages.items[2]);
    defer replayed.deinit();
    try std.testing.expectEqualStrings("shell_died", replayed.value.object.get("t").?.string);
    try std.testing.expectEqual(@as(i64, 1), replayed.value.object.get("cursor").?.integer);
    const exit_code = replayed.value.object.get("exit_code").?.object;
    try std.testing.expectEqualStrings("signal", exit_code.get("kind").?.string);
    try std.testing.expectEqual(@as(i64, 15), exit_code.get("value").?.integer);

    var after_cursor = try fanout.subscribe(.{
        .prefix = "sox-",
        .subscriber = "journal-test-2",
        .since = 1,
    }, &.{}, entries.items);
    var after_messages = try after_cursor.drainOwnedMessages(std.testing.allocator);
    defer freeMessages(&after_messages);
    try std.testing.expectEqual(@as(usize, 3), after_messages.items.len);
}

test "watch shell_detached publish round trips without death journal cursor" {
    const payload = "{\"op\":\"publish\",\"t\":\"shell_detached\",\"name\":\"sox-7\",\"ts\":1776451400}";
    const parsed = try watch.parsePublishRequest(std.testing.allocator, payload);
    defer watch.deinitPublishRequest(std.testing.allocator, parsed);

    switch (parsed) {
        .shell_detached => |detached| {
            try std.testing.expectEqualStrings("sox-7", detached.name);
            try std.testing.expectEqual(@as(?i64, 1776451400), detached.ts);
        },
        else => return error.UnexpectedPublishType,
    }

    const encoded = try watch.encodePublishRequest(std.testing.allocator, parsed);
    defer std.testing.allocator.free(encoded);
    try std.testing.expectEqualStrings(payload, encoded);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const socket_dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(socket_dir);

    const io = std.testing.io;

    watch.publishBestEffort(std.testing.allocator, io, socket_dir, parsed);

    var entries = try watch.loadDeathJournalSince(std.testing.allocator, io, socket_dir, 0);
    defer watch.deinitDeathJournalEntries(std.testing.allocator, &entries);
    try std.testing.expectEqual(@as(usize, 0), entries.items.len);

    const cursor_path = try std.fs.path.join(std.testing.allocator, &.{ socket_dir, "watch", "deaths.cursor" });
    defer std.testing.allocator.free(cursor_path);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.accessAbsolute(std.testing.io, cursor_path, .{}));
}

test "watch death journal loader filters before parsing by cursor" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const socket_dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(socket_dir);

    const io = std.testing.io;

    const journaled = try watch.appendDeathToJournal(std.testing.allocator, io, socket_dir, .{
        .name = "sox-old",
        .exit_code = .{ .code = 0 },
        .ts = 1234,
    });
    defer watch.deinitShellDiedOwned(std.testing.allocator, journaled);
    const journaled_2 = try watch.appendDeathToJournal(std.testing.allocator, io, socket_dir, .{
        .name = "sox-new",
        .exit_code = .{ .signal = 15 },
        .ts = 1235,
    });
    defer watch.deinitShellDiedOwned(std.testing.allocator, journaled_2);

    const journal_path = try watch.getDeathJournalPath(std.testing.allocator, socket_dir);
    defer std.testing.allocator.free(journal_path);
    {
        const file = try std.Io.Dir.openFileAbsolute(std.testing.io, journal_path, .{ .mode = .write_only });
        defer file.close(std.testing.io);
        var buf: [64]u8 = undefined;
        var w = std.Io.File.writer(file, std.testing.io, &buf);
        try w.seekTo(try file.length(std.testing.io));
        //         try w.interface.writeAll("{\"cursor\":1,\"event":");
        try w.interface.flush();
    }

    var entries = try watch.loadDeathJournalSince(std.testing.allocator, io, socket_dir, 1);
    defer watch.deinitDeathJournalEntries(std.testing.allocator, &entries);
    try std.testing.expectEqual(@as(usize, 1), entries.items.len);
    try std.testing.expectEqual(@as(u64, 2), entries.items[0].cursor);
    try std.testing.expectEqualStrings("sox-new", entries.items[0].died.name);
}

test "watch overflow emits one sentinel and closes subscriber using env override" {
    try setQueueMaxEnv("3");
    defer setQueueMaxEnv(null) catch {};

    var fanout = watch.Fanout.init(std.testing.allocator);
    defer fanout.deinit();

    var subscriber = try fanout.subscribe(.{
        .prefix = "",
        .subscriber = "overflow-test",
    }, &.{}, &.{});
    {
        var initial = try subscriber.drainOwnedMessages(std.testing.allocator);
        defer freeMessages(&initial);
    }

    try fanout.publishCreated(shell("sox-0", 1, 0, 10, "/tmp", "bash"));
    try fanout.publishCreated(shell("sox-1", 2, 0, 11, "/tmp", "bash"));
    try fanout.publishCreated(shell("sox-2", 3, 0, 12, "/tmp", "bash"));
    try fanout.publishCreated(shell("sox-3", 4, 0, 13, "/tmp", "bash"));

    var messages = try subscriber.drainOwnedMessages(std.testing.allocator);
    defer {
        for (messages.items) |msg| std.testing.allocator.free(msg);
        messages.deinit(std.testing.allocator);
    }

    try std.testing.expect(subscriber.closed);
    try std.testing.expectEqual(@as(usize, 1), messages.items.len);

    const overflow = try parseEvent(messages.items[0]);
    defer overflow.deinit();
    try std.testing.expectEqualStrings("overflow", overflow.value.object.get("t").?.string);
}

test "watch encodes exact json event shapes" {
    const begin = try watch.encodeEvent(std.testing.allocator, .{
        .snapshot_begin = .{ .sub_id = "sub-7f3a" },
    });
    defer std.testing.allocator.free(begin);
    try std.testing.expectEqualStrings(
        "{\"t\":\"snapshot_begin\",\"sub_id\":\"sub-7f3a\"}",
        begin,
    );

    const created = try watch.encodeEvent(std.testing.allocator, .{
        .shell_created = shell("sox-2", 9876, 0, 1776451399, "/home/ae", "bash -c 'echo hi'"),
    });
    defer std.testing.allocator.free(created);
    try std.testing.expectEqualStrings(
        "{\"t\":\"shell_created\",\"name\":\"sox-2\",\"pid\":9876,\"clients\":0,\"created_at\":1776451399,\"start_dir\":\"/home/ae\",\"cmd\":\"bash -c 'echo hi'\"}",
        created,
    );

    const detached = try watch.encodeEvent(std.testing.allocator, .{
        .shell_detached = .{ .name = "sox-2" },
    });
    defer std.testing.allocator.free(detached);
    try std.testing.expectEqualStrings(
        "{\"t\":\"shell_detached\",\"name\":\"sox-2\"}",
        detached,
    );

    const detached_ts = try watch.encodeEvent(std.testing.allocator, .{
        .shell_detached = .{ .name = "sox-2", .ts = 1776451400 },
    });
    defer std.testing.allocator.free(detached_ts);
    try std.testing.expectEqualStrings(
        "{\"t\":\"shell_detached\",\"name\":\"sox-2\",\"ts\":1776451400}",
        detached_ts,
    );

    const overflow = try watch.encodeEvent(std.testing.allocator, .overflow);
    defer std.testing.allocator.free(overflow);
    try std.testing.expectEqualStrings("{\"t\":\"overflow\"}", overflow);
}
