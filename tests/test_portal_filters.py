from __future__ import annotations

from datetime import date
from types import SimpleNamespace

from selenium.common.exceptions import WebDriverException

from transleg.domain.models import ReportName, ReportSpec
from transleg.infrastructure.portal import AleffPortalClient


class FakeBrowser:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}
        self.selects: dict[str, str] = {}
        self.cleared: list[str] = []
        self.clicked: list[str] = []
        self.driver = SimpleNamespace(execute_script=lambda *args, **kwargs: None)

    def wait_for_element(self, by: str, value: str):
        return value

    def find_element(self, by: str, value: str):
        return value

    def set_value_js(self, element: str, value: str) -> None:
        self.values[element] = value

    def select_value(self, field_id: str, value: str) -> None:
        self.selects[field_id] = value

    def clear_optional_field(self, field_id: str) -> bool:
        if field_id == "missingClear":
            return False
        self.cleared.append(field_id)
        return True

    def click_optional_field(self, field_id: str) -> bool:
        if field_id == "missingClick":
            return False
        if field_id == "hiddenClick":
            raise WebDriverException("element not interactable")
        self.clicked.append(field_id)
        return True


def test_fill_filters_ignores_missing_optional_filter_fields() -> None:
    spec = ReportSpec(
        report_name=ReportName.ISSUED_DOCUMENTS,
        display_name="Teste",
        menu_module_id="menu",
        report_code_id="123",
        report_link_fragment="/Relatorio",
        monitor_description="RELATORIO",
        file_prefix="Relatorio_",
        table_name="public.relatorio",
        conflict_columns=("id",),
        column_mapping={"Id": "id"},
        clear_fields=("missingClear", "presentClear"),
        click_fields=("missingClick", "hiddenClick", "presentClick"),
        select_fields={"ddlTipo": "A"},
    )
    browser = FakeBrowser()
    portal = AleffPortalClient(browser, SimpleNamespace())

    portal._fill_filters(spec, date(2026, 7, 12), date(2026, 7, 14))

    assert browser.values == {
        "txtDataInicial": "12/07/2026",
        "txtDataFinal": "14/07/2026",
    }
    assert browser.selects == {"ddlTipo": "A"}
    assert browser.cleared == ["presentClear"]
    assert browser.clicked == ["presentClick"]
