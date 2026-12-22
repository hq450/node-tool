const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const root_module = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .single_threaded = true,
        .strip = optimize != .Debug,
        .unwind_tables = if (optimize == .Debug) null else .none,
    });

    root_module.addCSourceFile(.{ .file = b.path("src/vendor/musl_sha256.c") });
    root_module.addCSourceFile(.{ .file = b.path("src/vendor/posix_regex.c") });

    const exe = b.addExecutable(.{
        .name = "node-tool",
        .root_module = root_module,
    });

    b.installArtifact(exe);

    const run_cmd = b.addRunArtifact(exe);
    if (b.args) |args| {
        run_cmd.addArgs(args);
    }
    const run_step = b.step("run", "Run node-tool");
    run_step.dependOn(&run_cmd.step);

    const tests = b.addTest(.{ .root_module = root_module });
    const test_step = b.step("test", "Run node-tool tests");
    // The CLI tests can write to stdout. Run standalone so their output
    // never shares the build runner's binary test protocol.
    const run_tests = std.Build.Step.Run.create(b, "run node-tool tests");
    run_tests.addArtifactArg(tests);
    run_tests.expectExitCode(0);
    test_step.dependOn(&run_tests.step);
}
