"""Use the common journal transport for Cobot chunk endpoint observations."""

from .enactive_arx import EnactiveArxJournal


class EnactiveCobotJournal(EnactiveArxJournal):
    def _validate_profile(self, profile):
        if (profile.get("robot_type") != "agilex_aloha"
                or profile.get("joint_units") != (["rad"] * 6 + ["m"]) * 2):
            raise ValueError("Cobot trace requires bimanual radian joints and metre grippers")

    @staticmethod
    def sample(event, prediction):
        actual = event["execution"]
        count = actual["executed_steps"]
        if type(count) is not int or count < 1:
            raise ValueError("Cobot receipt does not include an executed step")
        tail = [
            {**row, "target_index": 1}
            for row in actual["feedback_trace"]
            if row.get("target_index") == count
        ]
        sample = EnactiveArxJournal.sample({
            **event, "execution": {**actual, "executed_steps": 1, "feedback_trace": tail},
        }, prediction)
        return {**sample, "command_semantics": "cobot_confirmed_chunk_endpoint", "executed_steps": count}
