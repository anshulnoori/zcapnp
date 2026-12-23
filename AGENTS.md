# Commits

A commit message is a conventional-commit subject line, such as
`fix(rpc): end an io_uring session whose write fails`. Most commits need
nothing more.

Add a body only when the reason for the change is not clear from the
subject and the diff. Keep it to one or two sentences that say why the
code is now this way. Never write a story of the work in a commit message:
no account of how the bug was found or what was tried, no test runs, flake
rates, timings, or lanes, no "the test still fails without <commit>", and
no list of what the diff changed.
