import doctest
import importlib
import pkgutil

import lian2


def test_every_module_has_doctests_and_they_pass():
    found = False
    for module_info in pkgutil.iter_modules(lian2.__path__, "lian2."):
        if module_info.ispkg:
            continue
        module = importlib.import_module(module_info.name)
        tester = doctest.DocTestFinder()
        tests = [test for test in tester.find(module) if test.examples]
        assert tests, f"module {module_info.name} has no doctests"
        for test in tests:
            result = doctest.DocTestRunner().run(test)
            assert result.failed == 0, module_info.name
        found = True
    assert found
