"""Imagen Dropbox folders and the Upload Status Excel report."""

import io
import os
import re
from datetime import datetime

import pandas as pd


DAY_SHIFT_CHANNEL = "imagen_day_shift"
UPLOAD_STATUS_CHANNELS = frozenset(
    {
        "imagen_day_shift",
        "imagen_night_shift",
        "imagen_ntbp",
        "imagen_daily_consolidate",
    }
)
AGENT_SHIFT_SUFFIX = {
    "imagen_day_shift": "D",
    "imagen_night_shift": "N",
    "imagen_ntbp": "NTBP",
    "imagen_daily_consolidate": "DC",
}
REPORT_COLUMNS = ("Agent Name", "Patient Name", "Patient ID", "PDF Present")
PDF_ID_RE = re.compile(r"-([^-]+)-(?:BV|EV)\.pdf$", re.IGNORECASE)
_ENGLISH_MONTHS = (
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
)


def is_day_shift_channel(channel):
    return str(channel or "") == DAY_SHIFT_CHANNEL


def is_upload_status_channel(channel):
    return str(channel or "") in UPLOAD_STATUS_CHANNELS


def normalize_channel(channel):
    text = str(channel or "").strip()
    return text if text in UPLOAD_STATUS_CHANNELS else DAY_SHIFT_CHANNEL


def dropbox_root_path():
    raw = str(os.environ.get("DROPBOX_ROOT_PATH") or "/Imagen Allocation").strip()
    return raw.rstrip("/") or "/Imagen Allocation"


def english_month_name(report_date):
    return _ENGLISH_MONTHS[report_date.month - 1]


def agent_folder_name(agent_name, channel=None):
    agent = str(agent_name or "").strip()
    if not agent:
        return ""
    suffix = AGENT_SHIFT_SUFFIX.get(normalize_channel(channel), "D")
    return f"{agent}-{suffix}"


def agent_folder_path(report_date, agent_name, channel=None):
    folder = agent_folder_name(agent_name, channel)
    root = dropbox_root_path()
    year = f"{report_date.year:04d}"
    month = english_month_name(report_date)
    day = f"{report_date.day:02d}"
    return f"{root}/{year}/{month}/{day}/{folder}"


def folder_paths_to_create(report_date, agent_name, channel=None):
    """Year, month, day, and agent folders. Does not include the root path."""
    full = agent_folder_path(report_date, agent_name, channel)
    root = dropbox_root_path()
    relative = full[len(root) :].lstrip("/")
    parts = [part for part in relative.split("/") if part]
    paths = []
    current = root
    for part in parts:
        current = f"{current}/{part}"
        paths.append(current)
    return paths


def patient_id_text(value):
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    text = str(value).strip()
    if not text or text.lower() in {"nan", "none", "nat"}:
        return ""
    try:
        if text.endswith(".0") and text.replace(".", "", 1).replace("-", "", 1).isdigit():
            return str(int(float(text)))
    except (TypeError, ValueError):
        pass
    return text


def patient_name_text(value):
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    text = str(value).strip()
    if not text or text.lower() in {"nan", "none"}:
        return ""
    return text


def _find_column(df, predicate):
    if df is None or not hasattr(df, "columns"):
        return None
    for col in df.columns:
        if predicate(str(col).strip()):
            return col
    return None


def extract_expected_patient_rows(df, agent_name):
    agent_col = _find_column(
        df, lambda header: "agent" in header.lower() and "name" in header.lower()
    )
    name_col = _find_column(df, lambda header: header.lower() == "patient name")
    id_col = _find_column(df, lambda header: header.lower() == "(pms) patient id")
    wanted = str(agent_name or "").strip()
    rows = []
    if df is None or not hasattr(df, "iterrows"):
        return rows
    for _idx, row in df.iterrows():
        if agent_col is not None:
            row_agent = str(row.get(agent_col, "") or "").strip()
            if row_agent != wanted:
                continue
        name = patient_name_text(row.get(name_col, "") if name_col else "")
        patient_id = patient_id_text(row.get(id_col, "") if id_col else "")
        if not name and not patient_id:
            continue
        rows.append({"patient_name": name, "patient_id": patient_id})
    return rows


def replace_saved_expectation_rows(
    session, model, report_date, agent_name, rows, channel=DAY_SHIFT_CHANNEL
):
    agent = str(agent_name or "").strip()
    channel = normalize_channel(channel)
    session.query(model).filter_by(
        report_date=report_date, agent_name=agent, channel=channel
    ).delete()
    now = datetime.utcnow()
    for item in rows:
        session.add(
            model(
                report_date=report_date,
                agent_name=agent,
                patient_name=item.get("patient_name") or "",
                patient_id=item.get("patient_id") or "",
                channel=channel,
                created_at=now,
            )
        )
    session.commit()


def load_saved_rows(session, model, report_date):
    records = (
        session.query(model)
        .filter_by(report_date=report_date)
        .all()
    )
    return [
        {
            "agent_name": str(record.agent_name or "").strip(),
            "patient_name": str(record.patient_name or ""),
            "patient_id": str(record.patient_id or ""),
            "channel": normalize_channel(getattr(record, "channel", None)),
        }
        for record in records
    ]


def normalize_id_for_compare(value):
    # Same cleanup as the comparison-tool file piece: drop spaces and hyphens.
    return re.sub(r"[\s\-–—]+", "", str(value or "")).casefold()


def patient_id_from_filename(filename):
    match = PDF_ID_RE.search(str(filename or ""))
    if not match:
        return ""
    return match.group(1)


def pdf_ids_from_filenames(filenames):
    found = set()
    for name in filenames or []:
        patient_id = patient_id_from_filename(name)
        if patient_id:
            found.add(normalize_id_for_compare(patient_id))
    return found


def pdf_present_label(patient_id, filenames):
    saved = str(patient_id or "").strip()
    if not saved:
        return "NO"
    wanted = normalize_id_for_compare(saved)
    if wanted in pdf_ids_from_filenames(filenames):
        return "YES"
    return "NO"


def build_report_rows(saved_rows, files_by_agent):
    rows = []
    for item in saved_rows or []:
        agent = str(item.get("agent_name") or "").strip()
        patient_id = str(item.get("patient_id") or "")
        filenames = _filenames_for_row(files_by_agent, agent, item.get("channel"))
        rows.append(
            {
                "agent_name": agent,
                "patient_name": str(item.get("patient_name") or ""),
                "patient_id": patient_id,
                "pdf_present": pdf_present_label(patient_id, filenames),
            }
        )
    rows.sort(
        key=lambda row: (
            row["agent_name"].casefold(),
            row["patient_name"].casefold(),
            row["patient_id"],
        )
    )
    return rows


def report_download_name(report_date):
    return f"Upload Status {report_date.strftime('%m-%d-%Y')}.xlsx"


def build_report_workbook_bytes(rows):
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Font, PatternFill

    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "Upload Status"
    header_font = Font(bold=True, color="FFFFFF")
    header_fill = PatternFill("solid", fgColor="667EEA")
    for col_idx, header in enumerate(REPORT_COLUMNS, start=1):
        cell = sheet.cell(row=1, column=col_idx, value=header)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal="center")
    for row_idx, item in enumerate(rows or [], start=2):
        sheet.cell(row=row_idx, column=1, value=item.get("agent_name") or "")
        sheet.cell(row=row_idx, column=2, value=item.get("patient_name") or "")
        id_cell = sheet.cell(row=row_idx, column=3, value=str(item.get("patient_id") or ""))
        id_cell.number_format = "@"
        sheet.cell(row=row_idx, column=4, value=item.get("pdf_present") or "NO")
    buffer = io.BytesIO()
    workbook.save(buffer)
    buffer.seek(0)
    return buffer.getvalue()


def parse_report_date(raw):
    text = str(raw or "").strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%m-%d-%Y"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def _is_folder_exists_error(exc):
    error = getattr(exc, "error", None)
    try:
        if error is not None and error.is_path() and error.get_path().is_conflict():
            conflict = error.get_path().get_conflict()
            if conflict.is_folder():
                return True
    except Exception:
        pass
    text = str(exc or "").lower()
    return "conflict" in text and "folder" in text


def _is_not_found_error(exc):
    error = getattr(exc, "error", None)
    try:
        if error is not None and error.is_path() and error.get_path().is_not_found():
            return True
    except Exception:
        pass
    text = str(exc or "").lower()
    return "not_found" in text or "not found" in text


def ensure_folder(client, path):
    try:
        client.files_create_folder_v2(path)
        return True
    except Exception as exc:
        if _is_folder_exists_error(exc):
            return False
        raise


def ensure_agent_day_folders(client, report_date, agent_name, channel=None):
    created = []
    for path in folder_paths_to_create(report_date, agent_name, channel):
        if ensure_folder(client, path):
            created.append(path)
    return created


def list_folder_file_names(client, path):
    names = []
    try:
        result = client.files_list_folder(path)
        while True:
            for entry in result.entries:
                name = getattr(entry, "name", None)
                if not name:
                    continue
                type_name = type(entry).__name__
                if type_name == "FolderMetadata":
                    continue
                names.append(name)
            if not getattr(result, "has_more", False):
                break
            result = client.files_list_folder_continue(result.cursor)
    except Exception as exc:
        if _is_not_found_error(exc):
            return []
        raise
    return names


def _filenames_for_row(files_by_agent, agent, channel=None):
    files_by_agent = files_by_agent or {}
    channel = normalize_channel(channel)
    if (agent, channel) in files_by_agent:
        return files_by_agent[(agent, channel)]
    return files_by_agent.get(agent, [])


def list_agent_pdf_names(client, report_date, saved_rows):
    files_by_agent = {}
    for item in saved_rows or []:
        if isinstance(item, str):
            agent = item.strip()
            channel = DAY_SHIFT_CHANNEL
        else:
            agent = str(item.get("agent_name") or "").strip()
            channel = normalize_channel(item.get("channel"))
        if not agent:
            continue
        key = (agent, channel)
        if key in files_by_agent:
            continue
        path = agent_folder_path(report_date, agent, channel)
        files_by_agent[key] = list_folder_file_names(client, path)
    return files_by_agent


def build_dropbox_client():
    import dropbox
    from dropbox.common import PathRoot

    app_key = str(os.environ.get("DROPBOX_APP_KEY") or "").strip()
    app_secret = str(os.environ.get("DROPBOX_APP_SECRET") or "").strip()
    refresh_token = str(os.environ.get("DROPBOX_REFRESH_TOKEN") or "").strip()
    if not app_key or not app_secret or not refresh_token:
        raise RuntimeError(
            "Dropbox is not configured. Set DROPBOX_APP_KEY, "
            "DROPBOX_APP_SECRET, and DROPBOX_REFRESH_TOKEN."
        )
    client = dropbox.Dropbox(
        oauth2_refresh_token=refresh_token,
        app_key=app_key,
        app_secret=app_secret,
    )
    namespace_id = str(os.environ.get("DROPBOX_PATH_ROOT_NAMESPACE_ID") or "").strip()
    if namespace_id:
        client = client.with_path_root(PathRoot.namespace_id(namespace_id))
    return client


def after_successful_day_shift_send(
    session,
    model,
    df,
    agent_name,
    report_date,
    client=None,
    channel=DAY_SHIFT_CHANNEL,
):
    """Save expected patients, then create missing Dropbox folders.

    Returns a Dropbox error string, or None. Does not raise for Dropbox failures.
    """
    rows = extract_expected_patient_rows(df, agent_name)
    replace_saved_expectation_rows(
        session, model, report_date, agent_name, rows, channel=channel
    )
    try:
        dbx = client if client is not None else build_dropbox_client()
        ensure_agent_day_folders(dbx, report_date, agent_name, channel=channel)
    except Exception as exc:
        return str(exc)
    return None
