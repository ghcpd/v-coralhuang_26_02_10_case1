import sys, importlib
print(sys.path)
try:
    tests_core = importlib.import_module('tests.core')
    print('success', tests_core)
except Exception as e:
    print('error', e)
