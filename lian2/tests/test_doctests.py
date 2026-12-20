import doctest
import importlib
import pkgutil

import lian2


def test_every_module_has_doctests_and_they_pass():
    found = False
    for module_info in pkgutil.iter_modules(lian2.__path__, "lian2."):
        module = importlib.import_module(module_info.name)
        if module_info.name == "lian2":
            continue
        tester = doctest.DocTestFinder()
        tests = [test for test in tester.find(module) if test.examples]
        if module_info.name != "lian2.__init__":
            assert tests, f"module {module_info.name} has no doctests"
        for test in tester.find(module):
            result = doctest.DocTestRunner().run(test)
            assert result.failed == 0, module_info.name
        found = True
    assert found
