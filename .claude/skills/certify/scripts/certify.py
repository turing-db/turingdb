#!/usr/bin/env python3
"""The facts /certify decides on, and the certificate comments it posts and deletes.

facts reads the newest code-review run of this Claude Code session from the session's
transcripts, ties it to the pull request's head commit through the git reflog, and prints
both as JSON. post deletes every earlier certificate on the pull request, then posts a new
one. prune deletes earlier certificates and posts nothing.

Usage:
  certify.py facts [PR]
  certify.py post PR --sha SHA --categories C1,C2,...
  certify.py prune PR [--keep SHA]
"""

import argparse
import glob
import json
import os
import re
import subprocess
import sys
from datetime import datetime

MARKER = re.compile(r"<!-- claude-certify sha=([0-9a-f]{40}) -->")
CATEGORIES = ["correctness", "efficiency", "simplification", "test-coverage", "style", "other"]
BLOCKING = {"correctness", "efficiency"}
OUTPUT_PREVIEW_CHARS = 400


def run(args, stdin=None):
    result = subprocess.run(args, input=stdin, capture_output=True, text=True)
    if result.returncode != 0:
        sys.exit(f"certify: `{' '.join(args)}` failed: {result.stderr.strip()}")
    return result.stdout.strip()


def try_run(args):
    result = subprocess.run(args, capture_output=True, text=True)
    return result.stdout.strip() if result.returncode == 0 else None


def epoch(stamp):
    return datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()


def load_pull_request(number):
    fields = "number,url,state,headRefOid,headRefName,baseRefName,isCrossRepository"
    target = [str(number)] if number else []
    pull_request = json.loads(run(["gh", "pr", "view", *target, "--json", fields]))
    if pull_request["state"] != "OPEN":
        sys.exit(f"certify: PR #{pull_request['number']} is {pull_request['state'].lower()}")
    return pull_request


def remote_ref(pull_request):
    if pull_request["isCrossRepository"]:
        return None
    return f"refs/remotes/origin/{pull_request['headRefName']}"


def blocks_of(entry):
    content = (entry.get("message") or {}).get("content")
    if not isinstance(content, list):
        return []
    return [block for block in content if isinstance(block, dict)]


def text_of(content):
    if isinstance(content, str):
        return content
    return "\n".join(block.get("text", "") for block in content if isinstance(block, dict) and block.get("type") == "text")


def read_transcript(path):
    entries = []
    with open(path) as transcript:
        for line in transcript:
            try:
                entries.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return entries


def commands_of(entries):
    outputs = {}
    for entry in entries:
        if entry.get("type") != "user":
            continue
        for block in blocks_of(entry):
            if block.get("type") == "tool_result":
                outputs[block.get("tool_use_id")] = text_of(block.get("content") or "")

    commands = []
    for entry in entries:
        if entry.get("type") != "assistant":
            continue
        for block in blocks_of(entry):
            if block.get("type") != "tool_use" or block.get("name") != "Bash":
                continue
            command = (block.get("input") or {}).get("command", "")
            if not re.search(r"\b(git|gh)\b", command):
                continue
            output = outputs.get(block.get("id"), "")
            commands.append({
                "time": entry.get("timestamp"),
                "command": command,
                "outputLines": len(output.splitlines()),
                "output": output[:OUTPUT_PREVIEW_CHARS],
            })
    return commands


def findings_of(entries):
    for entry in reversed(entries):
        if entry.get("type") != "assistant":
            continue
        text = text_of(blocks_of(entry))
        if not text.strip():
            continue
        fence = text.find("```json")
        start = text.find("[", fence + len("```json") if fence >= 0 else 0)
        if start < 0:
            return None
        try:
            findings, _ = json.JSONDecoder().raw_decode(text, start)
        except json.JSONDecodeError:
            return None
        return findings if isinstance(findings, list) else None
    return None


def describe_review(meta, transcript_path, entries, stamps):
    prompt = text_of((entries[0].get("message") or {}).get("content") or "")
    target = re.match(r"Review target: `(.*)`$", prompt.split("\n", 1)[0])
    level = re.search(r"`(\w+) effort →", prompt)

    if meta.get("finished"):
        state = "finished"
    elif meta.get("stoppedByUser"):
        state = "stopped"
    else:
        state = "running"

    return {
        "description": meta.get("description"),
        "transcript": transcript_path,
        "target": target.group(1) if target else None,
        "level": level.group(1) if level else None,
        "state": state,
        "start": stamps[0],
        "end": stamps[-1],
        "commands": commands_of(entries),
        "findings": findings_of(entries) if state == "finished" else None,
    }


def load_reviews():
    session = os.environ.get("CLAUDE_CODE_SESSION_ID")
    if not session:
        sys.exit("certify: CLAUDE_CODE_SESSION_ID is not set, so this is not a Claude Code session")

    config = os.environ.get("CLAUDE_CONFIG_DIR", os.path.expanduser("~/.claude"))
    pattern = os.path.join(config, "projects", "*", session, "**", "agent-*.meta.json")
    reviews = []
    for meta_path in glob.glob(pattern, recursive=True):
        with open(meta_path) as meta_file:
            meta = json.load(meta_file)
        transcript_path = meta_path.removesuffix(".meta.json") + ".jsonl"
        if meta.get("name") != "code-review" or not os.path.exists(transcript_path):
            continue

        entries = read_transcript(transcript_path)
        stamps = [entry["timestamp"] for entry in entries if "timestamp" in entry]
        if stamps:
            reviews.append(describe_review(meta, transcript_path, entries, stamps))

    reviews.sort(key=lambda review: epoch(review["start"]))
    return reviews


def decisive_review():
    reviews = load_reviews()
    finished = [review for review in reviews if review["state"] == "finished"]
    review = finished[-1] if finished else None
    newer = [candidate for candidate in reviews if review is None or epoch(candidate["start"]) > epoch(review["start"])]
    running = [{"description": candidate["description"], "start": candidate["start"]} for candidate in newer if candidate["state"] == "running"]
    return review, running


def reflog(ref):
    output = try_run(["git", "log", "-g", "--date=unix", "--format=%H %gd", ref]) or ""
    moves = []
    for line in output.splitlines():
        sha, selector = line.split(" ", 1)
        stamp = re.search(r"@\{(\d+)\}$", selector)
        if stamp:
            moves.append((int(stamp.group(1)), sha))
    return moves


def ref_at(moves, when):
    return next((sha for stamp, sha in moves if stamp <= when), None)


def commit_facts(review, head, remote):
    start = epoch(review["start"])
    end = epoch(review["end"])

    head_moves = reflog("HEAD")
    head_at_start = ref_at(head_moves, start)
    moves_during_review = [sha for stamp, sha in head_moves if start < stamp <= end]
    remote_at_start = ref_at(reflog(remote), start) if remote else None

    texts = [review["target"] or ""] + [command["command"] for command in review["commands"]]
    named = any(head.startswith(token) for text in texts for token in re.findall(r"\b[0-9a-f]{7,40}\b", text))

    evidence = []
    if head_at_start == head and not moves_during_review:
        evidence.append("head")
    if remote_at_start == head:
        evidence.append("remote")
    if named:
        evidence.append("target")

    return {
        "headAtStart": head_at_start,
        "headMovesDuringReview": moves_during_review,
        "remoteAtStart": remote_at_start,
        "commitEvidence": evidence,
    }


def markdown_text(text):
    parts = " ".join(text.split()).split("`")
    for index in range(0, len(parts), 2):
        parts[index] = parts[index].replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    return "`".join(parts)


def render(login, level, sha, findings, categories):
    effort = f" at {level} effort" if level else ""
    lines = [
        f"<!-- claude-certify sha={sha} -->",
        "## ✅ Certified",
        "",
        f"{login} has run Claude code review{effort} on commit {sha} and found no correctness or efficiency findings.",
        "",
    ]

    remaining = sorted(zip(categories, findings), key=lambda pair: CATEGORIES.index(pair[0]))
    if not remaining:
        lines.append("No other findings remain.")
        return "\n".join(lines) + "\n"

    counts = ", ".join(f"{categories.count(category)} {category}" for category in CATEGORIES if category in categories)
    verb = "finding remains" if len(remaining) == 1 else "findings remain"
    lines += ["<details>", f"<summary>{len(remaining)} {verb}: {counts}</summary>", ""]
    for category, finding in remaining:
        location = finding.get("file") or ""
        if finding.get("line"):
            location += f":{finding['line']}"
        lines.append(f"- **{category}** `{location}`: {markdown_text(finding.get('summary') or '')}")
    lines += ["", "</details>"]
    return "\n".join(lines) + "\n"


def delete_certificates(number, keep):
    pages = json.loads(run(["gh", "api", "--paginate", "--slurp", f"repos/{{owner}}/{{repo}}/issues/{number}/comments"]))
    for comment in (comment for page in pages for comment in page):
        marker = MARKER.search(comment.get("body") or "")
        if marker is None or marker.group(1) == keep:
            continue
        deleted = try_run(["gh", "api", "-X", "DELETE", f"repos/{{owner}}/{{repo}}/issues/comments/{comment['id']}"]) is not None
        outcome = "deleted" if deleted else "could not delete"
        print(f"{outcome} the certificate for {marker.group(1)[:10]} by {comment['user']['login']}: {comment['html_url']}")


def command_facts(arguments):
    pull_request = load_pull_request(arguments.pr)
    head = pull_request["headRefOid"]
    base = pull_request["baseRefName"]

    if pull_request["isCrossRepository"]:
        try_run(["git", "fetch", "--quiet", "origin", base, f"pull/{pull_request['number']}/head"])
    else:
        try_run(["git", "fetch", "--quiet", "origin", base, pull_request["headRefName"]])

    review, running = decisive_review()
    if review is not None:
        review.update(commit_facts(review, head, remote_ref(pull_request)))

    facts = {
        "pullRequest": {
            "number": pull_request["number"],
            "url": pull_request["url"],
            "head": head,
            "headBranch": pull_request["headRefName"],
            "base": base,
            "mergeBase": try_run(["git", "merge-base", f"origin/{base}", head]),
        },
        "local": {
            "head": try_run(["git", "rev-parse", "HEAD"]),
            "branch": try_run(["git", "branch", "--show-current"]),
        },
        "review": review,
        "newerRunningReviews": running,
    }
    print(json.dumps(facts, indent=2, ensure_ascii=False))


def command_post(arguments):
    pull_request = load_pull_request(arguments.pr)
    head = pull_request["headRefOid"]
    if head != arguments.sha:
        sys.exit(f"certify: the head of PR #{arguments.pr} is now {head}, not {arguments.sha}")

    review, running = decisive_review()
    if running:
        sys.exit("certify: a newer code-review of this session is still running")
    if review is None:
        sys.exit("certify: this session has no finished code-review")
    if not commit_facts(review, head, remote_ref(pull_request))["commitEvidence"]:
        sys.exit(f"certify: nothing ties the newest code-review of this session to {head}")

    findings = review["findings"]
    if findings is None:
        sys.exit("certify: the findings of the newest code-review could not be read")

    categories = [category for category in arguments.categories.split(",") if category]
    if len(categories) != len(findings):
        sys.exit(f"certify: {len(categories)} categories for {len(findings)} findings")
    unknown = sorted(set(categories) - set(CATEGORIES))
    if unknown:
        sys.exit(f"certify: unknown categories {', '.join(unknown)}; use {', '.join(CATEGORIES)}")
    blocking = sorted(set(categories) & BLOCKING)
    if blocking:
        sys.exit(f"certify: {', '.join(blocking)} findings remain")

    login = run(["gh", "api", "user", "--jq", ".login"])
    body = render(login, review["level"], head, findings, categories)
    delete_certificates(pull_request["number"], None)
    print(run(["gh", "pr", "comment", str(pull_request["number"]), "--body-file", "-"], stdin=body))
    print(body)


def command_prune(arguments):
    if arguments.keep and not re.fullmatch(r"[0-9a-f]{40}", arguments.keep):
        sys.exit("certify: --keep takes a full 40-character commit sha")
    pull_request = load_pull_request(arguments.pr)
    delete_certificates(pull_request["number"], arguments.keep)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)

    facts = commands.add_parser("facts")
    facts.add_argument("pr", nargs="?", type=int)
    facts.set_defaults(handler=command_facts)

    post = commands.add_parser("post")
    post.add_argument("pr", type=int)
    post.add_argument("--sha", required=True)
    post.add_argument("--categories", required=True)
    post.set_defaults(handler=command_post)

    prune = commands.add_parser("prune")
    prune.add_argument("pr", type=int)
    prune.add_argument("--keep")
    prune.set_defaults(handler=command_prune)

    arguments = parser.parse_args()
    arguments.handler(arguments)


if __name__ == "__main__":
    main()
