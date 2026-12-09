"""Opt-in is a startup decision, shared by admission and advertisement."""
import pytest


@pytest.mark.asyncio
@pytest.mark.parametrize('value,expected', [(None, False), (False, False), ('true', False), (1, False), (True, True)])
async def test_opt_in_requires_boolean_true(tmp_path, monkeypatch, value, expected):
    import json
    from gateway.config import GatewayConfig
    from gateway.run import GatewayRunner
    from gateway.session_authority import initialize_session_authority
    from gateway import session_automation
    monkeypatch.setenv('HERMES_HOME', str(tmp_path))
    monkeypatch.setattr(session_automation, 'SHARED_THREAD_MEDIA_V1', False)
    (tmp_path / 'config.yaml').write_text(json.dumps({'gateway': {'shared_thread_attachments_v1': value}}))
    runner = GatewayRunner(GatewayConfig())
    from hermes_state import SessionDB
    await initialize_session_authority(runner, profile_id='fixture', instance_id='fixture', db=SessionDB(db_path=tmp_path / 'state.db'))
    assert session_automation.SHARED_THREAD_MEDIA_V1 is expected


@pytest.mark.asyncio
async def test_unsafe_private_storage_fails_closed(tmp_path, monkeypatch):
    from gateway.config import GatewayConfig
    from gateway.run import GatewayRunner
    from gateway.session_authority import initialize_session_authority
    from gateway import session_automation
    monkeypatch.setenv('HERMES_HOME', str(tmp_path))
    monkeypatch.setattr(session_automation, 'SHARED_THREAD_MEDIA_V1', False)
    (tmp_path / 'config.yaml').write_text('gateway:\n  shared_thread_attachments_v1: true\n')
    root = tmp_path / 'piper-shared-thread' / 'native-media-private'
    root.mkdir(parents=True, mode=0o700)
    (root / 'invalid').mkdir()
    runner = GatewayRunner(GatewayConfig())
    from hermes_state import SessionDB
    with pytest.raises(RuntimeError, match='recovery failed'):
        await initialize_session_authority(runner, profile_id='fixture', instance_id='fixture', db=SessionDB(db_path=tmp_path / 'state.db'))
    assert session_automation.SHARED_THREAD_MEDIA_V1 is False
    assert (root / 'invalid').exists()


@pytest.mark.asyncio
async def test_multiplex_opt_in_refused(tmp_path, monkeypatch):
    from gateway.config import GatewayConfig
    from gateway.run import GatewayRunner
    from gateway.session_authority import initialize_session_authority
    from gateway import session_automation
    monkeypatch.setenv('HERMES_HOME', str(tmp_path))
    monkeypatch.setattr(session_automation, 'SHARED_THREAD_MEDIA_V1', False)
    (tmp_path / 'config.yaml').write_text('gateway:\n  shared_thread_attachments_v1: true\n')
    cfg = GatewayConfig()
    cfg.multiplex_profiles = True
    runner = GatewayRunner(cfg)
    with pytest.raises(RuntimeError, match='multiplex'):
        await initialize_session_authority(runner, profile_id='fixture', instance_id='fixture')
    assert session_automation.SHARED_THREAD_MEDIA_V1 is False
