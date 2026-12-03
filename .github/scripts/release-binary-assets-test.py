"""Exercise release packaging without Docker, GitHub writes or product builds."""
from pathlib import Path
import json, os, subprocess, tarfile, tempfile, unittest

HERE = Path(__file__).resolve().parent
REV = "a" * 40
DIGEST = "example.invalid/block@sha256:" + "b" * 64

class ReleaseAssets(unittest.TestCase):
    def run_case(self, bad=None, existing=True, tag="v1.1.1"):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); tools=root/"tools"; tools.mkdir(); image=root/"image"; image.mkdir()
            expected={}
            for name in ("blockmaster", "blockvolume", "sw-block"):
                revision = "c"*40 if bad == name else REV
                data = (f"#!/bin/sh\necho '{name} revision={revision} modified=false'\n").encode()
                (image/name).write_bytes(data); (image/name).chmod(0o755); expected[name]=data
            log=root/"calls.jsonl"
            common = """#!/usr/bin/env python3
import json,os,pathlib,shutil,sys
args=sys.argv[1:]
with open(os.environ['CALLS'],'a') as f: f.write(json.dumps([pathlib.Path(sys.argv[0]).name,*args])+chr(10))
"""
            (tools/"docker").write_text(common+"""
if args[0]=='create': print('owned-container')
elif args[0]=='cp': shutil.copy2(pathlib.Path(os.environ['IMAGE'])/args[1].rsplit('/',1)[1],args[2])
""")
            (tools/"gh").write_text(common+"""
if args[:2]==['release','view']: sys.exit(0 if os.environ['EXISTING']=='1' else 1)
""")
            for tool in tools.iterdir(): tool.chmod(0o755)
            out=root/"assets"
            env=dict(os.environ,PATH=str(tools)+os.pathsep+os.environ['PATH'],CALLS=str(log),IMAGE=str(image),EXISTING=str(int(existing)),GITHUB_REPOSITORY='example/block')
            result=subprocess.run(['bash',str(HERE/'release-binary-assets.sh'),DIGEST,REV,tag,str(out)],env=env,capture_output=True,text=True,timeout=15)
            calls=[json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
            if bad:
                self.assertNotEqual(result.returncode,0,result.stdout)
                self.assertIn('revision mismatch',result.stderr)
                self.assertFalse(any(c[0]=='gh' for c in calls),calls)
                self.assertFalse((out/'SHA256SUMS').exists())
            else:
                self.assertEqual(result.returncode,0,result.stderr)
                archive=out/f'sw-block-{tag}-linux-amd64.tar.gz'
                with tarfile.open(archive) as tar:
                    self.assertEqual(set(tar.getnames()),set(expected))
                    for name,data in expected.items(): self.assertEqual(tar.extractfile(name).read(),data)
                subprocess.run(['sha256sum','--check','SHA256SUMS'],cwd=out,check=True,capture_output=True)
                command='upload' if existing else 'create'
                self.assertTrue(any(c[:3]==['gh','release',command] for c in calls),calls)
                if '-rc' in tag: self.assertIn('--prerelease',next(c for c in calls if c[:3]==['gh','release','create']))
            self.assertEqual(calls[0],['docker','pull',DIGEST])
            self.assertIn(['docker','create',DIGEST],calls)
            self.assertEqual(calls[-1],['docker','rm','owned-container'])

    def test_upload_unchanged_bytes_and_checksums(self): self.run_case()
    def test_create_prerelease(self): self.run_case(existing=False,tag='v1.1.1-rc1')
    def test_each_binary_must_match_revision(self):
        for name in ('blockmaster','blockvolume','sw-block'):
            with self.subTest(binary=name): self.run_case(bad=name)

if __name__=='__main__': unittest.main()
