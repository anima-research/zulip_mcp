import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import {
  isPathInsideRoot,
  parseUploadRoots,
  resolveUploadPath,
  resolveUploadPolicy,
  type UploadPolicy,
} from '../src/uploads.ts';

function makeTmpDir(prefix = 'zulip-confinement-'): string {
  return realpathSync(mkdtempSync(join(tmpdir(), prefix)));
}

function makePolicy(roots: Map<string, string>): UploadPolicy {
  return {
    roots,
    maxBytes: 1024 * 1024,
    maxTotalBytes: 4 * 1024 * 1024,
    maxCount: 10,
  };
}

test('isPathInsideRoot rejects prefix collisions, traversal, null bytes, and respects allowEqual', () => {
  // Prefix collisions: /tmp/up vs /tmp/uploads2
  assert.equal(isPathInsideRoot('/tmp/up/file.txt', '/tmp/up'), true);
  assert.equal(isPathInsideRoot('/tmp/up/nested/dir/file.txt', '/tmp/up'), true);
  assert.equal(isPathInsideRoot('/tmp/uploads2/file.txt', '/tmp/up'), false);
  assert.equal(isPathInsideRoot('/tmp/up2/file.txt', '/tmp/up'), false);
  assert.equal(isPathInsideRoot('/tmp/up (deleted)', '/tmp/up'), false);
  assert.equal(isPathInsideRoot('/tmp/up/file.txt (deleted)', '/tmp/up'), true);

  // Trailing slash normalization
  assert.equal(isPathInsideRoot('/tmp/up/file.txt', '/tmp/up/'), true);
  assert.equal(isPathInsideRoot('/tmp/uploads2/file.txt', '/tmp/up/'), false);

  // Filesystem root edge case
  assert.equal(isPathInsideRoot('/etc/passwd', '/'), true);
  assert.equal(isPathInsideRoot('/', '/', { allowEqual: false }), false);
  assert.equal(isPathInsideRoot('/', '/', { allowEqual: true }), true);

  // Equal path handling
  assert.equal(isPathInsideRoot('/tmp/up', '/tmp/up'), false);
  assert.equal(isPathInsideRoot('/tmp/up', '/tmp/up', { allowEqual: true }), true);

  // .. traversal vs legitimate filenames starting with ".."
  assert.equal(isPathInsideRoot('/tmp/up/../secret.txt', '/tmp/up'), false);
  assert.equal(isPathInsideRoot('/tmp/up/sub/../../secret.txt', '/tmp/up'), false);
  assert.equal(isPathInsideRoot('/tmp/up/..hidden.txt', '/tmp/up'), true);
  assert.equal(isPathInsideRoot('/tmp/up/sub/..foo/bar.txt', '/tmp/up'), true);

  // Null bytes and empty strings
  assert.equal(isPathInsideRoot('/tmp/up/a\0b.txt', '/tmp/up'), false);
  assert.equal(isPathInsideRoot('/tmp/up/a.txt', '/tmp/up\0'), false);
  assert.equal(isPathInsideRoot('', '/tmp/up'), false);
  assert.equal(isPathInsideRoot('/tmp/up/a.txt', ''), false);

  // Case sensitivity (fail closed on mismatched case)
  assert.equal(isPathInsideRoot('/tmp/UP/file.txt', '/tmp/up'), false);
});

test('parseUploadRoots & resolveUploadPolicy reject null bytes and non-directory roots, and canonicalize symlinks', () => {
  const base = makeTmpDir();
  try {
    const realDir = join(base, 'real-root');
    const linkDir = join(base, 'link-root');
    const regularFile = join(base, 'plain.txt');
    const brokenLink = join(base, 'broken-root');
    mkdirSync(realDir);
    symlinkSync(realDir, linkDir);
    writeFileSync(regularFile, 'hello');
    symlinkSync(join(base, 'does-not-exist'), brokenLink);

    // Symlinked directory root canonicalizes to the real directory
    const roots = parseUploadRoots(`linked=${linkDir}`, base);
    assert.equal(roots.get('linked'), realDir);

    // resolveUploadPolicy propagates roots from env
    const policy = resolveUploadPolicy({ ZULIP_UPLOAD_ROOTS: `linked=${linkDir}` });
    assert.equal(policy.roots.get('linked'), realDir);

    // Null byte in root directory path is rejected
    assert.throws(
      () => parseUploadRoots(`bad=${realDir}\0/evil`, base),
      /null byte/,
    );

    // Regular file cannot be configured as an upload root
    assert.throws(
      () => parseUploadRoots(`file=${regularFile}`, base),
      /not a directory/,
    );

    // Broken symlink cannot be configured as an upload root
    assert.throws(
      () => parseUploadRoots(`broken=${brokenLink}`, base),
      /ZULIP_UPLOAD_ROOTS: root "broken"/,
    );
  } finally {
    rmSync(base, { recursive: true, force: true });
  }
});

test('resolveUploadPath permits valid nested files and internal symlinks while rejecting all traversal and symlink escapes', async () => {
  const base = makeTmpDir();
  try {
    const upRoot = join(base, 'up');
    const collisionDir = join(base, 'uploads2');
    const outsideDir = join(base, 'outside');

    mkdirSync(join(upRoot, 'sub', 'deep'), { recursive: true });
    mkdirSync(collisionDir, { recursive: true });
    mkdirSync(outsideDir, { recursive: true });

    const validFile = join(upRoot, 'sub', 'deep', 'report.md');
    const dotDotNamedFile = join(upRoot, '..notes.txt');
    const collisionSecret = join(collisionDir, 'secret.txt');
    const outsideSecret = join(outsideDir, 'secret.txt');

    writeFileSync(validFile, '# nested report');
    writeFileSync(dotDotNamedFile, 'valid file whose name starts with two dots');
    writeFileSync(collisionSecret, 'PREFIX COLLISION SECRET');
    writeFileSync(outsideSecret, 'OUTSIDE SECRET');

    // Internal valid symlinks
    symlinkSync(validFile, join(upRoot, 'alias-abs.md'));
    symlinkSync(join('sub', 'deep', 'report.md'), join(upRoot, 'alias-rel.md'));
    symlinkSync(join(upRoot, 'sub'), join(upRoot, 'sub-link'));
    symlinkSync(join(upRoot, 'alias-rel.md'), join(upRoot, 'chain-in.md'));

    // Escaping symlinks (direct, relative, prefix collision, parent component, broken, chains, bounce-back)
    symlinkSync(outsideSecret, join(upRoot, 'escape-abs.txt'));
    symlinkSync(join('..', 'outside', 'secret.txt'), join(upRoot, 'escape-rel.txt'));
    symlinkSync(collisionSecret, join(upRoot, 'escape-prefix.txt'));
    symlinkSync(outsideDir, join(upRoot, 'parent-escape'));
    symlinkSync(join(outsideDir, 'missing-target.txt'), join(upRoot, 'broken-escape-abs.txt'));
    symlinkSync(join('..', 'outside', 'missing-target.txt'), join(upRoot, 'broken-escape-rel.txt'));
    symlinkSync(join(outsideDir, 'missing-dir'), join(upRoot, 'broken-parent-escape'));
    symlinkSync(join(upRoot, 'escape-abs.txt'), join(upRoot, 'chain-escape.txt'));
    symlinkSync(join(upRoot, 'broken-escape-abs.txt'), join(upRoot, 'chain-broken-escape.txt'));
    // Bounce-back: symlink inside root -> outside dir -> symlink back to valid file inside root
    symlinkSync(validFile, join(outsideDir, 'bounce-back.md'));

    // Broken symlink pointing inside root
    symlinkSync(join('.', 'does-not-exist.md'), join(upRoot, 'broken-inside.md'));

    // Symlink loop inside root
    symlinkSync(join(upRoot, 'loop-b'), join(upRoot, 'loop-a'));
    symlinkSync(join(upRoot, 'loop-a'), join(upRoot, 'loop-b'));

    // Symlink pointing to the root itself
    symlinkSync('.', join(upRoot, 'self-root'));

    const policy = makePolicy(new Map([['up', upRoot]]));

    // --- Valid resolutions ---
    for (const valid of [
      'up/sub/deep/report.md',
      'up/sub/deep/../deep/report.md',
      'up/./sub/deep/report.md',
      'up/alias-abs.md',
      'up/alias-rel.md',
      'up/sub-link/deep/report.md',
      'up/chain-in.md',
    ]) {
      const resolved = await resolveUploadPath(valid, policy);
      assert.equal(resolved.canonical, validFile, `expected ${valid} to resolve to validFile`);
      assert.equal(resolved.rootDir, upRoot);
      assert.equal(resolved.rootName, 'up');
    }

    const dotDotResolved = await resolveUploadPath('up/..notes.txt', policy);
    assert.equal(dotDotResolved.canonical, dotDotNamedFile);

    // --- Traversal & prefix collision escapes ---
    for (const traversal of [
      'up/../outside/secret.txt',
      'up/../uploads2/secret.txt',
      'up/sub/../../outside/secret.txt',
      'up/sub/deep/../../../uploads2/secret.txt',
      'up/..',
      'up//etc/passwd',
      'up///etc/passwd',
      `up/${outsideSecret}`,
    ]) {
      await assert.rejects(
        resolveUploadPath(traversal, policy),
        /resolves outside upload root "up"/,
        `expected traversal "${traversal}" to be rejected as outside`,
      );
    }

    // --- Root-self references ---
    for (const selfRef of ['up', 'up/', 'up/.', 'up/sub/..', 'up/self-root']) {
      await assert.rejects(
        resolveUploadPath(selfRef, policy),
        /names a root, not a file/,
        `expected "${selfRef}" to be rejected as naming the root`,
      );
    }

    // --- Null byte injection ---
    for (const withNull of [
      'up/sub/deep/report.md\0.png',
      'up/sub/\0report.md',
      'up\0/sub/deep/report.md',
      '\0up/sub/deep/report.md',
    ]) {
      await assert.rejects(
        resolveUploadPath(withNull, policy),
        /null byte/,
        `expected null-byte path to be rejected`,
      );
    }

    // --- Absolute paths, drive letters, and backslash separators ---
    for (const absPath of [
      validFile,
      '/etc/passwd',
      '\\etc\\passwd',
      'C:/Windows/win.ini',
      'C:\\Windows\\win.ini',
    ]) {
      await assert.rejects(
        resolveUploadPath(absPath, policy),
        /paths are root-relative/,
        `expected "${absPath}" to be rejected as non-root-relative`,
      );
    }
    for (const backslashPath of [
      'up\\..\\outside\\secret.txt',
      'up/..\\outside\\secret.txt',
      'up/sub\\..\\..\\outside\\secret.txt',
    ]) {
      await assert.rejects(
        resolveUploadPath(backslashPath, policy),
        /must use "\/" separators/,
        `expected backslash path "${backslashPath}" to be rejected`,
      );
    }

    // --- Symlink escapes (existing, parent-component, missing target under parent escape, broken, chained, bounce-back) ---
    for (const symlinkEscape of [
      'up/escape-abs.txt',
      'up/escape-rel.txt',
      'up/escape-prefix.txt',
      'up/parent-escape/secret.txt',
      'up/parent-escape/nonexistent.txt', // must NOT leak ENOENT existence oracle
      'up/broken-escape-abs.txt',
      'up/broken-escape-rel.txt',
      'up/broken-parent-escape/anything.txt',
      'up/chain-escape.txt',
      'up/chain-broken-escape.txt',
      'up/parent-escape/bounce-back.md',
    ]) {
      await assert.rejects(
        resolveUploadPath(symlinkEscape, policy),
        /resolves outside upload root "up"/,
        `expected symlink escape "${symlinkEscape}" to be rejected as outside`,
      );
    }

    // --- Internal broken symlink & symlink loop ---
    await assert.rejects(resolveUploadPath('up/broken-inside.md', policy), /not found/);
    await assert.rejects(resolveUploadPath('up/loop-a', policy), /too many symbolic links/);

    // --- Case sensitivity on root names ---
    await assert.rejects(resolveUploadPath('UP/sub/deep/report.md', policy), /unknown upload root "UP"/);
  } finally {
    rmSync(base, { recursive: true, force: true });
  }
});

test('resolveUploadPath canonicalizes an uncanonicalized or symlinked rootDir in UploadPolicy', async () => {
  const base = makeTmpDir();
  try {
    const realRoot = join(base, 'real');
    const symlinkedRoot = join(base, 'link-to-real');
    const outside = join(base, 'outside.txt');
    mkdirSync(join(realRoot, 'dir'), { recursive: true });
    writeFileSync(join(realRoot, 'dir', 'ok.txt'), 'ok');
    writeFileSync(outside, 'secret');
    symlinkSync(realRoot, symlinkedRoot);
    symlinkSync(outside, join(realRoot, 'escape.txt'));

    // Caller passes symlinked root with a trailing slash directly in policy
    const policy = makePolicy(new Map([['docs', `${symlinkedRoot}/`]]));
    const resolved = await resolveUploadPath('docs/dir/ok.txt', policy);
    assert.equal(resolved.canonical, join(realRoot, 'dir', 'ok.txt'));
    assert.equal(resolved.rootDir, realRoot);

    await assert.rejects(resolveUploadPath('docs/escape.txt', policy), /resolves outside upload root "docs"/);
    await assert.rejects(resolveUploadPath('docs/../outside.txt', policy), /resolves outside upload root "docs"/);
  } finally {
    rmSync(base, { recursive: true, force: true });
  }
});

test('property: randomized path-confinement matrix always enforces strict root containment', async () => {
  const base = makeTmpDir();
  try {
    const root = join(base, 'up');
    const siblingPrefix = join(base, 'uploads2');
    const siblingOther = join(base, 'other');
    mkdirSync(join(root, 'a', 'b'), { recursive: true });
    mkdirSync(siblingPrefix, { recursive: true });
    mkdirSync(siblingOther, { recursive: true });

    const insideFiles = [
      'top.txt',
      'a/mid.txt',
      'a/b/leaf.txt',
      'a/..double-dot-file.txt',
    ];
    for (const rel of insideFiles) writeFileSync(join(root, rel), rel);
    writeFileSync(join(siblingPrefix, 'p.txt'), 'secret-prefix');
    writeFileSync(join(siblingOther, 'o.txt'), 'secret-other');
    symlinkSync(join(siblingPrefix, 'p.txt'), join(root, 'a', 'sym-prefix.txt'));
    symlinkSync(siblingOther, join(root, 'a', 'sym-dir'));
    symlinkSync(join(siblingOther, 'ghost.txt'), join(root, 'a', 'sym-broken.txt'));
    symlinkSync(join(root, 'a', 'b', 'leaf.txt'), join(root, 'a', 'sym-valid.txt'));

    const policy = makePolicy(new Map([['up', root]]));

    // Deterministic pseudo-random generator for reproducible property checks
    let seed = 0x5eed1234;
    const nextInt = (max: number) => {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      return seed % max;
    };

    const validCandidates = [
      'up/top.txt',
      'up/a/mid.txt',
      'up/a/b/leaf.txt',
      'up/a/..double-dot-file.txt',
      'up/a/./b/../b/leaf.txt',
      'up/a/sym-valid.txt',
    ];
    const escapingCandidates = [
      'up/../uploads2/p.txt',
      'up/../other/o.txt',
      'up/a/../../uploads2/p.txt',
      'up/a/b/../../../other/o.txt',
      'up/a/sym-prefix.txt',
      'up/a/sym-dir/o.txt',
      'up/a/sym-dir/missing.txt',
      'up/a/sym-broken.txt',
      'up//etc/passwd',
      'up/top.txt\0.jpg',
      'up/a\\..\\..\\uploads2\\p.txt',
      'up/.',
      'up/a/..',
    ];

    for (let i = 0; i < 120; i++) {
      const useValid = nextInt(2) === 0;
      if (useValid) {
        const pathArg = validCandidates[nextInt(validCandidates.length)];
        const res = await resolveUploadPath(pathArg, policy);
        assert.equal(isPathInsideRoot(res.canonical, root), true, `resolved path must stay inside root: ${res.canonical}`);
        assert.equal(resolve(res.canonical), res.canonical);
      } else {
        const pathArg = escapingCandidates[nextInt(escapingCandidates.length)];
        await assert.rejects(
          resolveUploadPath(pathArg, policy),
          Error,
          `escaping candidate must always reject: ${pathArg}`,
        );
      }
    }
  } finally {
    rmSync(base, { recursive: true, force: true });
  }
});
