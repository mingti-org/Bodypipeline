"""Server result preview search contracts."""

from pathlib import Path

WEB = Path(__file__).parents[1] / "pipeline" / "web"


def test_result_preview_has_dataset_search():
    page = (WEB / "index.html").read_text()
    script = (WEB / "app.js").read_text()

    assert 'id="result-search"' in page
    assert "搜索数据集" in page
    assert "数据集名称、任务 ID 或 instruction" in page
    assert '$("result-search").oninput' in script
    assert 'state.q = $("result-search").value.trim()' in script
    assert "没有匹配" in script
