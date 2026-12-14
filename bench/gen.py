#!/usr/bin/env python3
"""Generate a credential-free Terraform config with N resources.

Usage: bench/gen.py [--no-indexed-refs | --dense] <N> <out_dir>

--no-indexed-refs: for_each groups use only each.key instead of referencing
  random_id.cntG[0].hex (oxid <= 0.4.4 rejects indexed references with
  "Missing resource instance key").

--dense: four equal groups instead: random_id.a (count) and null_resource.b (count,
  each instance referencing random_id.a[count.index]), random_id.c (for_each) and
  null_resource.d (for_each, referencing random_id.c[each.key]). Every instance of b/d
  needs one instance of a/c, which a per-resource dependency graph makes quadratic.
  A good -target is null_resource.b[0].

Shape (fractions of N, remainder goes to fan-out):
  40% chains of depth 10: random_id head -> 9 null_resource links, each
      referencing the predecessor's .id
  25% fan-out: one random_pet root; null_resources referencing root.id
      plus independent random_pets (half each)
  15% count: random_id groups with count = 10
  10% for_each: null_resource groups with for_each over 10 keys, each
      referencing a counted random_id
   5% time_static (independent)
Only hashicorp/null, hashicorp/random, hashicorp/time are used.
"""
import os
import sys

CHAIN_DEPTH = 10
GROUP = 10

HEADER = """terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
    time   = { source = "hashicorp/time", version = "0.13.1" }
  }
}

provider "null" {}
provider "random" {}
provider "time" {}
"""


def generate(n, indexed_refs=True):
    """Return (hcl_text, resource_count)."""
    out = [HEADER]
    count = 0

    n_chains = (n * 40 // 100) // CHAIN_DEPTH
    n_count_groups = (n * 15 // 100) // GROUP
    n_fe_groups = min((n * 10 // 100) // GROUP, max(n_count_groups, 1))
    n_time = n * 5 // 100

    for c in range(n_chains):
        out.append(f'resource "random_id" "c{c}_0" {{\n  byte_length = 4\n}}\n')
        for d in range(1, CHAIN_DEPTH):
            prev = "random_id" if d == 1 else "null_resource"
            out.append(
                f'resource "null_resource" "c{c}_{d}" {{\n'
                f'  triggers = {{\n    prev = {prev}.c{c}_{d - 1}.id\n  }}\n}}\n'
            )
        count += CHAIN_DEPTH

    for g in range(n_count_groups):
        out.append(
            f'resource "random_id" "cnt{g}" {{\n  count       = {GROUP}\n  byte_length = 4\n}}\n'
        )
        count += GROUP

    keys = ", ".join(f'"k{i}"' for i in range(GROUP))
    for g in range(n_fe_groups):
        # for_each groups hang off a counted resource when one exists
        seed = f"random_id.cnt{g}[0].hex" if n_count_groups and indexed_refs else "each.key"
        out.append(
            f'resource "null_resource" "fe{g}" {{\n'
            f'  for_each = toset([{keys}])\n'
            f'  triggers = {{\n    key  = each.key\n    seed = {seed}\n  }}\n}}\n'
        )
        count += GROUP

    for t in range(n_time):
        out.append(f'resource "time_static" "t{t}" {{}}\n')
        count += 1

    # Fan-out fills the remainder: root + dependents + independent pets.
    remaining = n - count
    if remaining > 0:
        out.append('resource "random_pet" "root" {\n  length = 2\n}\n')
        count += 1
        remaining -= 1
        dependents = remaining // 2
        for i in range(dependents):
            out.append(
                f'resource "null_resource" "fan{i}" {{\n'
                f'  triggers = {{\n    root = random_pet.root.id\n  }}\n}}\n'
            )
        for i in range(remaining - dependents):
            out.append(f'resource "random_pet" "pet{i}" {{\n  length = 2\n}}\n')
        count += remaining

    return "\n".join(out), count


def generate_dense(n):
    """Return (hcl_text, resource_count) for --dense."""
    q, keys = n // 4, ", ".join(f'"k{i}"' for i in range(n // 4))
    out = [
        HEADER,
        f'resource "random_id" "a" {{\n  count       = {q}\n  byte_length = 4\n}}\n',
        f'resource "null_resource" "b" {{\n  count = {q}\n'
        f'  triggers = {{\n    a = random_id.a[count.index].id\n  }}\n}}\n',
        f'resource "random_id" "c" {{\n  for_each    = toset([{keys}])\n  byte_length = 4\n}}\n',
        f'resource "null_resource" "d" {{\n  for_each = toset([{keys}])\n'
        f'  triggers = {{\n    c = random_id.c[each.key].id\n  }}\n}}\n',
    ]
    return "\n".join(out), 4 * q


def main():
    args = sys.argv[1:]
    indexed_refs = "--no-indexed-refs" not in args
    dense = "--dense" in args
    args = [a for a in args if a not in ("--no-indexed-refs", "--dense")]
    if len(args) != 2:
        sys.exit("usage: gen.py [--no-indexed-refs | --dense] <N> <out_dir>")
    n = int(args[0])
    if dense and (n % 4 or not indexed_refs):
        sys.exit("--dense needs N divisible by 4 and no --no-indexed-refs")
    text, count = generate_dense(n) if dense else generate(n, indexed_refs)
    assert count == n, f"generated {count} resources, wanted {n}"
    os.makedirs(args[1], exist_ok=True)
    with open(os.path.join(args[1], "main.tf"), "w") as f:
        f.write(text)
    print(f"wrote {count} resources to {args[1]}/main.tf")


if __name__ == "__main__":
    main()
