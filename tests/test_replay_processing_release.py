from types import SimpleNamespace
from pipeline.client.inference import InferenceService


def test_offline_training_does_not_block_reset_or_stop_the_learner():
    training=dict(phase='updating',session_active=False,lease_claimed=False,standby=True,
                  running=False,awaiting_label=False,background_processing=True)
    assert not InferenceService._arm_controls_busy({'stage2':{'rl_training':training}})
    assert InferenceService._arm_controls_busy({'native':{'rlt_leased':True},'stage2':{'rl_training':training}})
    assert InferenceService._arm_controls_busy({'stage2':{'rl_training':{**training,'awaiting_label':True}}})
    provider=object.__new__(InferenceService)
    finished=[];commands=[]
    provider.rlt_session=SimpleNamespace(active=lambda:True,
        snapshot=lambda:{'prepare_only':True,'phase':'running'},finish=lambda **kw:finished.append(kw))
    provider._resident_training_state=lambda:training
    provider.urls={'inference':'http://executor.test'}
    provider.call=lambda method,url,body:(commands.append(body) or {'ok':True,'control_revision':3})
    provider._state=lambda mode:{'running':False,'control_pending':False,
        'last_control_result':{'action':'robot_quiesce','revision':3,'ok':True}}
    provider.quiesce()
    assert commands==[{'action':'robot_quiesce'}] and not finished
