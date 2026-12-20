import pytest

from lian import dispatcher


def test_debug_connect_checks_kwargs_and_imports_helper():
    old_debug = dispatcher.DEBUG
    dispatcher.DEBUG = True
    try:
        signal = dispatcher.Signal()

        def bad_receiver(sender):
            pass

        def good_receiver(sender, **kwargs):
            pass

        with pytest.raises(ValueError):
            signal.connect(bad_receiver, weak=False)
        signal.connect(good_receiver, weak=False)
        assert signal.has_listeners()
    finally:
        dispatcher.DEBUG = old_debug


def test_send_and_send_robust():
    signal = dispatcher.Signal()
    received = []

    def receiver(sender, **kwargs):
        received.append(kwargs['value'])
        return 'ok'

    def broken(sender, **kwargs):
        raise RuntimeError('broken')

    signal.connect(receiver, weak=False)
    assert signal.send(sender=None, value=1) == [(receiver, 'ok')]

    robust = dispatcher.Signal()
    robust.connect(receiver, weak=False)
    robust.connect(broken, weak=False)
    responses = robust.send_robust(sender=None, value=2)
    assert received == [1, 2]
    assert any(isinstance(response, RuntimeError) for _, response in responses)
