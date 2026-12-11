# CLAUDE.md

## Layout

- The root package, `stdiomux`, is the stdio link. `yamux/` is a fork of libp2p/go-yamux.
- To merge an upstream go-yamux release into the fork, use a subtree merge:
  `git merge -X subtree=yamux <tag>`. Keep the fork wire-compatible with stock yamux.

## Checks

Run `go vet ./...`, `go test ./...` and `go test -race ./...` before each commit.

## Bug reports

Bug reports written by AI agents are welcome. Give as much detail as you can:

- what you expected and what happened, with any error, panic or stack dump in full;
- the versions of stdiomux, Go and the OS, and whether the other end runs stock yamux;
- the link involved (an ssh channel, a pipe, a shaped network) and its speed and delay;
- a minimal reproduction, ideally a failing Go test;
- what you've already tried or ruled out, and any guess at the cause, marked as a guess.

## Bug fixes: break, then fix

A bug fix is two commits, in this order:

1. **Break**: a test that reproduces the bug. On its own, this commit must fail that test,
   and only that test, for the reason the bug describes. Say in the message how it fails.
2. **Fix**: the change that makes the test pass, with every check passing.

This shows the test catches the bug and the change fixes it. Don't squash the two
commits together.

## Pull requests: adversarial review first

Before opening a PR, or pushing changes to one, get a round of adversarial review: a
reviewer who didn't write the change and who tries to break it. For example, a separate
agent given the diff, not the author's reasoning. The reviewer looks for:

- inputs, timings and interleavings that make the change fail, including races, deadlocks
  and leaks;
- whether a break/fix test fails without the fix and passes with it;
- wire compatibility with stock yamux, for changes under `yamux/`.

Fix what the review finds, or say in the PR why a finding doesn't apply. Summarise the
review in the PR description.

## Public repository

This repository is public. Commits, tags, PR text and files must not reference private
infrastructure, hosts, internal projects or sessions.
