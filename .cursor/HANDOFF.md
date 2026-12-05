# Dropbox upload status — handoff

Implement this in **excel-allocation** (`app.py` and a new helper module). The comparison tool only defines the PDF file name agents upload. It does not create Dropbox folders and it does not build this report.

The user confirmed this design. Do not reopen the choices below.

## What the user wants

Three steps:

1. **Create folders when a Day Shift allocation email is sent.** Menu path: Email Allocations → Email Agents Allocations, channel dropdown **Day Shift** (`allocation_channel` = `imagen_day_shift`).
2. **Agents upload the generated PDF themselves** into their own folder. No code uploads those PDFs.
3. **A new admin page** compares the patients from that send with the file names in Dropbox and downloads one Excel file.

Night Shift, NTBP, Daily Consolidate, EV, Dental BV, NH, General, auditor, pending, and mismatch emails do not create folders and do not write these rows.

## Folder path

Use the India date of the successful send (`_ist_today_date()` / `get_ist_today_date_str()` already exist).

```
{DROPBOX_ROOT_PATH}/{Year}/{Month}/{Day}/{Agent Name}
```

Example for 5 Dec 2026, agent `Jane Agent`:

```
/Imagen Allocation/2026/December/05/Jane Agent
```

- Year: `2026` (`%Y`)
- Month: full English name, `December` (`%B`)
- Day: zero-padded day of month, `05` (`%d`)
- Agent folder: the Agent Name used for that email, stripped

Create a level only when it is missing. If the year, month, date, or agent folder already exists, leave it alone. Do not rename, delete, move, or upload into it. A later Day Shift email the same day adds only agent folders that are not there yet. A second successful email to the same agent the same day does not replace the folder or the files already in it.

Create folders only after that agent's email send has succeeded. If Dropbox then fails, do not undo the email. Include the Dropbox error in the JSON the Email Agents page already returns so the admin can see it.

Both send paths must do this:

- `send_email_to_agent` in `app.py` (single agent)
- `send_email_to_all_agents` in `app.py` (each agent whose email succeeds)

Skip agents the existing code already skips (`email_sent_agents`, missing email, no rows). Folder creation runs only for agents this request actually emailed.

## Save the expected patients

The report runs later, when `email_allocation_data` may already be gone. On each successful Day Shift send, persist that agent's rows for the IST send date.

Suggested table `day_shift_upload_expectations` (new Flask-Migrate revision; current head at the time of this handoff is `d1e2f3a4b5c6` — check `flask db heads` before chaining):

- `report_date` (date, IST day of the send)
- `agent_name`
- `patient_name`
- `patient_id` (the `(PMS) Patient ID` text)
- `created_at`

On a new successful send for the same `report_date` + `agent_name`, replace that agent's saved rows with the rows in the email just sent. Do not touch Dropbox while replacing rows.

Columns on the allocation frame (same detection the email send already uses):

- Agent Name: header contains `agent` and `name`
- Patient Name: header `Patient Name`
- `(PMS) Patient ID`

Store the ID as text. `67890.0` from pandas becomes `67890`. Keep leading zeros. Skip rows with both name and ID blank.

`AllocationOutboundSend` only records that an email was sent. It does not store patient rows. Do not overload it for this report.

## Report page

New submenu under **Email Allocations**, next to Email Agents Allocations. Not a tab inside Email Agents. Suggested submenu id `upload-status`, label **Upload Status**. Follow the existing `switchAdminMenu('email-allocation', ...)` / `current_submenu` pattern and add a matching content block. Admin only.

The page has a date picker (default IST today) and one button that downloads a workbook.

**One worksheet**, not one sheet per agent. Columns, in this order:

| Agent Name | Patient Name | Patient ID | PDF Present |
| --- | --- | --- | --- |

`PDF Present` is `YES` or `NO`. Sort by agent name, then patient name. Download name: `Upload Status 12-05-2026.xlsx`. Patient ID cells stay text so Excel does not drop leading zeros.

If that date has no saved rows, return a clear error. Do not invent rows from Dropbox files that are not on the saved list.

## YES / NO rule

List PDF file names inside that agent's folder for the selected date. Do not download file bytes. A row is **YES** when any PDF in **that agent's** folder has the same patient ID as the saved `(PMS) Patient ID`.

The ID in the file name is the segment immediately before `-BV.pdf` or `-EV.pdf`:

```
Joslin, Cendy-Paramount DentalHRI-67890-BV.pdf  →  67890
Jane Doe-Aetna-12345-EV.pdf                     →  12345
```

Regex: `-([^-]+)-(?:BV|EV)\.pdf$` on the file name, case-insensitive. Either BV or EV is enough. Do not take the ID from the start of the name. Patient and payer text can contain hyphens. A `/` in a payer is not in the file name (`Paramount Dental/HRI` is stored as `Paramount DentalHRI`); the ID is still the piece before `-BV` or `-EV`.

The comparison tool removes `-` from the patient ID before it builds that piece, so `AB-12345` is stored in the file name as `AB12345`. Compare only after the same cleanup on both strings: remove spaces and hyphens (`-`, `–`, `—`), then ignore case.

```
saved (PMS) Patient ID     AB-12345     →  ab12345
file name piece            AB12345      →  ab12345
result                     YES
```

Do not compare the raw saved ID to the raw file piece. `AB-12345` will not equal `AB12345` until both sides drop hyphens.

These stay **NO**:

- File name has no `-{id}-BV.pdf` or `-{id}-EV.pdf` ending (`Nolan, Allison-Guardian.pdf`, Dropbox “conflicted copy”, `67890-BV (1).pdf`)
- The matching file is in a different agent's folder, or only in the date folder
- Saved patient ID is blank
- The ID differs by leading zeros (`00123` vs `123`)

The same ID on two saved rows (for example primary and secondary) is YES on both when one matching file exists.

## Dropbox setup the app needs

Nothing is configured yet. Do not hardcode tokens. Read env vars (python-dotenv is already a dependency):

- `DROPBOX_APP_KEY`
- `DROPBOX_APP_SECRET`
- `DROPBOX_REFRESH_TOKEN`
- `DROPBOX_ROOT_PATH` — confirmed on the account root as `/Imagen Allocation`. The folder already exists. Do not create or rename it.

Use a refresh token. Dropbox access tokens expire after about four hours.

Add the official `dropbox` package to `requirements.txt`. Call `files_create_folder_v2` when creating a missing folder, and treat “folder already exists” as success. Call `files_list_folder` (and `files_list_folder_continue`) to read file names. Scopes the app must enable:

- `files.metadata.read` — list folders and file names
- `files.content.write` — create folders

If the main folder is in a Dropbox Business team space and the token's root cannot see it, also support `DROPBOX_PATH_ROOT_NAMESPACE_ID` on the Dropbox client path root. Personal Dropbox does not need that.

Put logic in a new module (for example `dropbox_upload_status.py`). Keep `app.py` changes to the two send functions, the model, the menu, and thin routes. `app.py` is already very large.

## Where the file name comes from

Agents generate the PDF in the **excel-comparison-tool** Imagen Row Form (Process BV / Process EV). `output_pdf_download_name` in `imagen_row_form.py` names the download:

```
{patient_name}-{pms_payer}-{pms_patient_id}-BV.pdf
{patient_name}-{pms_payer}-{pms_patient_id}-EV.pdf
```

Characters `/ \ : * ? " < > |` are removed from each part before the name is built. Hyphens are removed from `(PMS) Patient ID` only, so that ID stays one piece before `-BV` or `-EV`. The comparison tool does not upload to Dropbox.

## Tests

Cover, without a live Dropbox account:

- Missing folders are created; an existing folder is not treated as an error
- A second send does not delete or replace remote files
- Only `imagen_day_shift` writes rows and creates folders
- Saved rows for the same agent and date are replaced
- `67890` matches `...-67890-BV.pdf` and `...-67890-ev.pdf`
- Saved `AB-12345` matches a file ending in `-AB12345-BV.pdf` or `-AB12345-EV.pdf`
- A file in another agent's folder is NO
- A name without the `-ID-BV/EV` ending is NO
- The workbook is one sheet with the four columns above

## Out of scope

- Uploading PDFs for the agent
- Night Shift or any channel other than Day Shift
- One sheet per agent
- Changing the comparison-tool file name
- Using `AllocationOutboundSend` or the Day Shift consolidation upload (`DayShiftFile`) as the expected-patient list
