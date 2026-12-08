import os
os.environ['PORT'] = '8080'
os.environ.setdefault('DAV_PASS', 'dav2026')
os.environ.setdefault('BRIDGE_DATA', '/tmp/bridge-data')
_here = os.path.dirname(os.path.abspath(__file__))
os.chdir(_here)
src = open(os.path.join(_here, 'apiserver.py'), encoding='utf-8-sig').read()
exec(compile(src, 'apiserver.py', 'exec'))
