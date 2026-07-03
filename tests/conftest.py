import pytest
from workspace_runtime import planning
from workspace_runtime.planning import PlanBatch

@pytest.fixture(autouse=True)
def _default_stub_planner():
    async def _empty(goal, view):
        return PlanBatch(nodes=[])
    planning.set_planner(_empty)
    yield
