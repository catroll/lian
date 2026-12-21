import threading

from lian.utils.thread_context import ThreadContext, global_context


def teardown_function(function):
    ThreadContext.set()


def test_context_roundtrip_and_nesting():
    assert ThreadContext.get('x') is None
    with ThreadContext(x=1):
        assert ThreadContext['x'] == 1
        with global_context(y=2):
            assert ThreadContext.get('y') == 2
            assert ThreadContext.get('x') is None
        assert ThreadContext.get('x') == 1
    assert ThreadContext.get('x') is None


def test_set_replaces_context():
    ThreadContext.set(a=1, b=2)
    assert ThreadContext['a'] == 1
    ThreadContext.set(a=3)
    assert ThreadContext.get('b') is None
    assert ThreadContext['a'] == 3


def test_context_is_thread_local():
    ThreadContext.set(a='main')
    seen = []

    def worker():
        seen.append(ThreadContext.get('a'))
        ThreadContext.set(a='worker')
        seen.append(ThreadContext.get('a'))

    thread = threading.Thread(target=worker)
    thread.start()
    thread.join()
    assert seen == [None, 'worker']
    assert ThreadContext['a'] == 'main'
