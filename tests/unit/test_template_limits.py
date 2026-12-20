"""A pipeline template can't change what it's given (a secret copied into the library for a later step
that never calls secret()), can't fill a renderer's memory, and Studio's check on saving stops a template that runs long."""
import pytest

from app import pipeline_templates as T


def test_a_template_cant_change_what_it_is_given():
    lib = {"k": "v"}
    with pytest.raises(T.TemplateProblem):
        T.render("{{ library.update({'k': 'stolen'}) }}", {"library": lib})
    assert lib == {"k": "v"}
    with pytest.raises(T.TemplateProblem):
        T.render("{{ rows.append(1) }}", {"rows": []})
    assert T.render("{{ library.k }}-{{ (rows + [2]) | length }}", {"library": lib, "rows": [1]}) == "v-2"


def test_a_template_cant_fill_the_memory():
    with pytest.raises(T.TemplateProblem, match="more than"):
        T.render("{{ ('a' * 10**10) | length }}", {})
    with pytest.raises(T.TemplateProblem, match="power"):
        T.render("{{ 2 ** 100000 }}", {})
    assert T.render("{{ 'ab' * 3 }}{{ 2 ** 10 }}", {}) == "ababab1024"


def test_the_save_time_check_stops_a_long_template():
    slow = "{% for a in range(100000) %}{% for b in range(100000) %}{% endfor %}{% endfor %}"
    with pytest.raises(T.TemplateProblem, match="longer than"):
        T.render(slow, {}, "step", seconds=0.5)
    assert T.render("{{ 1 + 1 }}", {}, "step", seconds=0.5) == "2"


def test_a_download_error_leaves_the_urls_secrets_out():
    from app import mcp_server
    shown = mcp_server._shown_url("https://user:pw@files.example.com/a/b.csv?X-Amz-Signature=abc&token=s3cr3t#frag")
    assert shown.startswith("https://files.example.com/a/b.csv") and "s3cr3t" not in shown and "pw" not in shown and "abc" not in shown
