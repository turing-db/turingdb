---
name: certify
description: Post a ✅ certificate on a pull request when this session's last /code-review covered the PR's head commit and found no correctness or efficiency finding
argument-hint: "[PR number]"
disable-model-invocation: true
allowed-tools: Bash, Read, Grep
---

# Certify

Post a comment on a pull request, with a green tick, saying that a Claude code review of its
head commit found no correctness or efficiency finding. The other findings go in a collapsed
section. /certify reviews nothing and fixes nothing. It reads the last `/code-review` of this
session, and a review run in another session does not count.

The review /certify accepts most directly is one run on the PR's branch, with no change to a
tracked file, over the whole PR:

```
/code-review xhigh origin/<base>...HEAD
```

`$ARGUMENTS` may name the PR. Default: the PR of the current branch.

`<base directory>` below is the path printed at the top of this skill when it loads. Use it
as printed.

## 1. Read the facts

```bash
python3 <base directory>/scripts/certify.py facts $ARGUMENTS
```

It exits with an error when there is no open PR. Stop there and say so.

Otherwise it prints the PR (`head` is the commit GitHub shows, `mergeBase` its merge base
with the base branch) and the newest finished code-review of this session: its target, its
effort level, when it started and ended, the git and gh commands it ran with the start of
their output, and its findings. `commitEvidence` lists what ties that review to the PR's
head commit:

- `head`: HEAD was the head commit when the review started, and did not move until it ended.
- `remote`: `origin/<head branch>` was the head commit when the review started.
- `target`: the review's target or one of its commands names the head commit.

When `newerRunningReviews` is not empty, a newer review is still running. Tell the user to
run /certify once it finishes, and stop without touching the PR.

## 2. Did the review cover the head commit?

All four must hold:

1. `review` is not null.
2. `commitEvidence` holds the evidence that matches how the review read the code: `head`
   for a diff ending at `HEAD`, `remote` for `gh pr diff` or another read from GitHub,
   `target` for a diff ending at the named commit.
3. It read the whole PR diff. Its diff starts at `mergeBase` or earlier: `origin/main...HEAD`,
   `<base>...HEAD`, `git diff <mergeBase> <head>`, or `gh pr diff <number>`. For a diff from a
   ref, check `git merge-base --is-ancestor $(git merge-base <ref> <head>) <mergeBase>`. A
   diff from `@{upstream}` or `HEAD~1`, of one commit, or limited to some paths covers part
   of the PR and does not count.
4. It read no uncommitted change. No command output shows a modified tracked file: not
   `git diff HEAD`, not `git diff` with no range, not `git status`. Such a review covered a
   working tree, not the commit.

When one fails, there is no review of the head commit. Go to step 4.

## 3. Classify the findings

Read the code at each finding, then give it one category:

- `correctness`: wrong output, a crash, lost data, undefined behaviour, or a check that can
  be bypassed.
- `efficiency`: time or memory spent for nothing.
- `simplification`: reuse, dead code, or a simpler shape for the same behaviour.
- `test-coverage`: a behaviour no test pins.
- `style`: a broken CLAUDE.md style or comment rule.
- `other`: anything else, such as the wording of an error message.

The category is the kind of defect, not its size or its severity. A real bug is correctness
however small, and a `nit` or `pre_existing` bug is still correctness. A finding between
correctness and another category is correctness. /certify drops no finding and rejects none
as a false positive: it reports what the review found.

## 4. Post or prune

When the review covered the head commit and no finding is correctness or efficiency, post
the certificate:

```bash
python3 <base directory>/scripts/certify.py post <number> --sha <head> --categories <c1>,<c2>,...
```

Give one category per finding, in the order the facts list them, and `--categories ""` when
there are none. The script checks again that `<head>` is still the PR's head commit, that the
newest review is tied to it, and that no category is correctness or efficiency. It deletes
every earlier certificate on the PR, then posts the new one and prints its URL and body.
The comment opens with ✅, names the user, the effort level and the commit, and lists the
remaining findings in a collapsed section.

Otherwise post nothing, and delete the certificates that no longer hold:

- No review of the head commit: delete the certificates of other commits, and keep one for
  the head commit, which an earlier review earned.

  ```bash
  python3 <base directory>/scripts/certify.py prune <number> --keep <head>
  ```

- A correctness or efficiency finding in a review of the head commit: delete them all. This
  review contradicts a certificate for the same commit.

  ```bash
  python3 <base directory>/scripts/certify.py prune <number>
  ```

Never edit the PR's body or title, and post no other comment.

## 5. Report

A few plain lines: the PR, its head commit, and the verdict. On success, the comment URL and
how many findings remain. On failure, the check that failed, or the correctness and
efficiency findings by `file:line`, and what to run next. Then the certificates deleted, and
any the script could not delete.
