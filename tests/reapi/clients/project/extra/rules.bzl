"""Outputs that are directories and symlinks, and an action that reads them."""

def _extra(ctx):
    tree = ctx.actions.declare_directory("tree")
    ctx.actions.run_shell(
        outputs = [tree],
        arguments = [tree.path],
        command = "mkdir -p $1/d/e && echo one > $1/one && echo two > $1/d/e/two && chmod +x $1/one && ln -s d/e/two $1/link",
        mnemonic = "Tree",
    )
    link = ctx.actions.declare_file("linked")
    ctx.actions.symlink(output = link, target_file = ctx.file.text)
    bare = ctx.actions.declare_symlink("bare")
    ctx.actions.symlink(output = bare, target_path = "nowhere")
    joined = ctx.actions.declare_file("joined")
    ctx.actions.run_shell(
        inputs = [tree, link, bare],
        outputs = [joined],
        arguments = [tree.path, link.path, bare.path, joined.path],
        command = "(cat $1/one $1/d/e/two $1/link $2; readlink $3) > $4",
        mnemonic = "Join",
    )
    script = ctx.actions.declare_file("script")
    ctx.actions.write(script, "#!/bin/sh\necho ran > $1\n", is_executable = True)
    ran = ctx.actions.declare_file("script.out")
    ctx.actions.run(executable = script, outputs = [ran], arguments = [ran.path], mnemonic = "Script")
    return DefaultInfo(files = depset([tree, joined, ran]))

extra = rule(_extra, attrs = {"text": attr.label(allow_single_file = True)})
