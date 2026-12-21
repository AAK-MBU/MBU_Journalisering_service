"""This module contains the main process of the robot."""

import json
import xml.etree.ElementTree as ET

from mbu_dev_shared_components.database.connection import RPAConnection
from mbu_dev_shared_components.getorganized.objects import CaseDataJson
from mbu_dev_shared_components.utils.db_stored_procedure_executor import (
    execute_stored_procedure,
)

from case_manager import journalize_process as jp
from case_manager import ppr_journalization
from case_manager.case_handler import CaseHandler
from case_manager.document_handler import DocumentHandler
from case_manager.helper_functions import notify_stakeholders
from config import LOG_CONTEXT, LOG_DB, MAX_FORM_RETRIES


def main_process(form, credentials, cases_metadata, db_env="PROD") -> None:
    """Do the primary process of the robot."""

    # Setup handlers
    case_handler = CaseHandler(
        credentials["go_api_endpoint"],
        credentials["go_api_username"],
        credentials["go_api_password"],
    )
    case_data_handler = CaseDataJson()
    document_handler = DocumentHandler(
        credentials["go_api_endpoint"],
        credentials["go_api_username"],
        credentials["go_api_password"],
    )

    # Extract form data and metadata
    os2formwebform_id = form["os2formwebform_id"]
    case_metadata = cases_metadata[os2formwebform_id]
    case_metadata["os2formwebform_id"] = (
        os2formwebform_id  # Pass webformid into case_metadata to retrieve later
    )
    process_name = case_metadata["description"]
    form_id = form["form_id"]
    form_submitted_date = form["form_submitted_date"]
    parsed_form_data = json.loads(form["form_data"])

    person_full_name = None
    case_folder_id = None
    case_id = None
    case_title = None
    case_rel_url = None

    create_new_go_case = True
    filename_appendage = ""

    context = f"{LOG_CONTEXT} ({process_name})"

    # Get status params
    (
        status_params_inprogress,
        status_params_success,
        status_params_failed,
        status_params_manual,
    ) = get_status_params(form_id)

    # When status is set to "InProgress" attempt_count is incremented in SQL database
    execute_stored_procedure(
        credentials["DbConnectionString"],
        case_metadata["spUpdateProcessStatus"],
        status_params_inprogress,
    )

    # Check whether GO-api is running
    jp.health_check(
        case_handler=case_handler,
        conn_string=credentials["DbConnectionString"],
        form_id=form_id,
        update_response_data=case_metadata["spUpdateResponseData"],
        update_process_status=case_metadata["spUpdateProcessStatus"],
        process_status_params_failed=status_params_failed,
    )

    try:
        ssn = extract_ssn(
            os2formwebform_id=os2formwebform_id,
            parsed_form_data=parsed_form_data,
        )

        if ssn is None:
            if os2formwebform_id in ("indmeldelse_i_modtagelsesklasse"):
                with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
                    rpa_conn.log_event(
                        LOG_DB,
                        "INFO",
                        "No SSN. Setting status as manual.",
                        context,
                    )
                execute_stored_procedure(
                    credentials["DbConnectionString"],
                    case_metadata["spUpdateProcessStatus"],
                    status_params_manual,
                )
                return None
            if os2formwebform_id not in (
                "respekt_for_graenser",
                "respekt_for_graenser_privat",
                "indmeld_kraenkelser_af_boern",
            ):
                raise ValueError("SSN is None")

    except ValueError as e:
        message = "Error extracting SSN"
        handle_error(
            message=message,
            case_metadata=case_metadata,
            error=e,
            context=context,
            credentials=credentials,
            form_id=form_id,
            case_id=case_id,
            db_env=db_env,
            form=form,
        )
    if not form["attempt_count"] or form["attempt_count"] == 0:
        with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
            rpa_conn.log_event(
                LOG_DB,
                "INFO",
                f"Beginning journalizing - {form_id = }, {form_submitted_date = }, {os2formwebform_id = }",
                context=context,
            )
    else:
        with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
            rpa_conn.log_event(
                LOG_DB,
                "INFO",
                f"Retrying journalizing - {form_id = }, {form_submitted_date = }, {os2formwebform_id = }, attempt number: {form['attempt_count'] + 1}",
                context=context,
            )

    case_data = json.loads(case_metadata["caseData"])

    if cases_metadata[os2formwebform_id]["caseType"] == "BOR":
        with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
            rpa_conn.log_event(
                log_db=LOG_DB,
                level="INFO",
                message="Looking up the citizen.",
                context=context,
            )
        try:
            person_full_name, person_go_id = jp.contact_lookup(
                case_handler=case_handler,
                ssn=ssn,
                conn_string=credentials["DbConnectionString"],
                update_response_data=case_metadata["spUpdateResponseData"],
                update_process_status=case_metadata["spUpdateProcessStatus"],
                process_status_params_failed=status_params_failed,
                form_id=form_id,
            )
        except Exception as e:
            message = "Error looking up the citizen"
            handle_error(
                message=message,
                case_metadata=case_metadata,
                error=e,
                context=context,
                credentials=credentials,
                form_id=form_id,
                case_id=case_id,
                db_env=db_env,
                form=form,
            )
        with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
            rpa_conn.log_event(
                LOG_DB,
                "INFO",
                "Checking for existing citizen folder.",
                context=context,
            )
        try:
            case_folder_id = jp.check_case_folder(
                case_handler=case_handler,
                case_data_handler=case_data_handler,
                case_type=case_metadata["caseType"],
                person_full_name=person_full_name,
                person_go_id=person_go_id,
                ssn=ssn,
                conn_string=credentials["DbConnectionString"],
                update_response_data=case_metadata["spUpdateResponseData"],
                update_process_status=case_metadata["spUpdateProcessStatus"],
                process_status_params_failed=status_params_failed,
                form_id=form_id,
                db_env=db_env,
            )
        except Exception as e:
            message = "Error checking for existing citizen folder."
            handle_error(
                message=message,
                case_metadata=case_metadata,
                error=e,
                context=context,
                credentials=credentials,
                form_id=form_id,
                case_id=case_id,
                db_env=db_env,
                form=form,
            )
        if not case_folder_id:
            with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
                rpa_conn.log_event(
                    LOG_DB,
                    "INFO",
                    "Creating citizen folder.",
                    context=context,
                )
            try:
                case_folder_id = jp.create_case_folder(
                    case_handler=case_handler,
                    case_type=case_metadata["caseType"],
                    person_full_name=person_full_name,
                    person_go_id=person_go_id,
                    ssn=ssn,
                    conn_string=credentials["DbConnectionString"],
                    update_response_data=case_metadata["spUpdateResponseData"],
                    update_process_status=case_metadata["spUpdateProcessStatus"],
                    process_status_params_failed=status_params_failed,
                    form_id=form_id,
                )
            except Exception as e:
                message = "Error creating citizen folder."
                handle_error(
                    message=message,
                    case_metadata=case_metadata,
                    error=e,
                    context=context,
                    credentials=credentials,
                    form_id=form_id,
                    case_id=case_id,
                    db_env=db_env,
                    form=form,
                )

    elif cases_metadata[os2formwebform_id]["caseType"] == "PPR":
        create_new_go_case = False

        with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
            rpa_conn.log_event(
                log_db=LOG_DB,
                level="INFO",
                message="Looking up the citizen.",
                context=context,
            )
        try:
            person_full_name, person_go_id = jp.contact_lookup(
                case_handler=case_handler,
                ssn=ssn,
                conn_string=credentials["DbConnectionString"],
                update_response_data=case_metadata["spUpdateResponseData"],
                update_process_status=case_metadata["spUpdateProcessStatus"],
                process_status_params_failed=status_params_failed,
                form_id=form_id,
            )
        except Exception as e:
            message = "Error looking up the citizen"
            handle_error(
                message=message,
                case_metadata=case_metadata,
                error=e,
                context=context,
                credentials=credentials,
                form_id=form_id,
                case_id=case_id,
                db_env=db_env,
                form=form,
            )

        with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
            rpa_conn.log_event(
                LOG_DB,
                "INFO",
                "Checking for existing PPR Befordring foranstaltningsmappe.",
                context=context,
            )
        try:
            befordring_result = ppr_journalization.check_for_befordring_case(
                case_handler=case_handler,
                case_data_handler=case_data_handler,
                case_type=case_metadata["caseType"],
                person_full_name=person_full_name,
                person_go_id=person_go_id,
                ssn=ssn,
                conn_string=credentials["DbConnectionString"],
                update_process_status=case_metadata["spUpdateProcessStatus"],
                process_status_params_failed=status_params_failed,
            )

            if befordring_result:
                ppr_case_id = befordring_result.get("ppr_case_id")
                befordring_case_id = befordring_result.get("befordring_case_id")

                if ppr_case_id:
                    try:
                        case_reopened = ppr_journalization.ensure_ppr_case_open(
                            case_handler=case_handler,
                            ppr_case_id=ppr_case_id,
                            conn_string=credentials["DbConnectionString"],
                            update_process_status=case_metadata["spUpdateProcessStatus"],
                            process_status_params_failed=status_params_failed,
                        )
                        if case_reopened:
                            with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
                                rpa_conn.log_event(
                                    LOG_DB,
                                    "INFO",
                                    f"PPR case {ppr_case_id} was closed - reopened it.",
                                    context=context,
                                )
                    except Exception as e:
                        message = "Error ensuring PPR case is open."
                        handle_error(
                            message=message,
                            case_metadata=case_metadata,
                            error=e,
                            context=context,
                            credentials=credentials,
                            form_id=form_id,
                            case_id=case_id,
                            db_env=db_env,
                            form=form,
                        )

                if befordring_case_id:
                    case_id = befordring_case_id
                    case_title = f"Kørsel til {person_full_name}"
                    # Fetch the relative URL from the existing case
                    _meta = case_handler.get_case_metadata(f"/_goapi/Cases/Metadata/{case_id}")
                    if _meta.ok:
                        _attrib = ET.fromstring(_meta.json().get("Metadata", "")).attrib
                        case_rel_url = _attrib.get("ows_CaseUrl", "")
                    else:
                        case_rel_url = ""

                elif ppr_case_id:
                    # we then have to create the befordring case - the case id for the created befordring case, is attached to the var case_id
                    case_id, case_title, case_rel_url = ppr_journalization.create_befordring_case(
                        case_handler=case_handler,
                        parsed_form_data=parsed_form_data,
                        os2form_webform_id=os2formwebform_id,
                        case_type=case_metadata["caseType"],
                        case_data=case_data,
                        conn_string=credentials["DbConnectionString"],
                        update_response_data=case_metadata["spUpdateResponseData"],
                        update_process_status=case_metadata["spUpdateProcessStatus"],
                        process_status_params_failed=status_params_failed,
                        form_id=form_id,
                        ppr_case_id=ppr_case_id,
                        person_full_name=person_full_name,
                        person_go_id=person_go_id,
                        person_ssn=ssn,
                    )

            else:
                # Neither exists, create both parent PPR case and befordring sub-case
                with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
                    rpa_conn.log_event(
                        LOG_DB,
                        "INFO",
                        "Creating new PPR case folder.",
                        context=context,
                    )
                try:
                    ppr_case_id = ppr_journalization.create_case_folder(
                        case_handler=case_handler,
                        case_type=case_metadata["caseType"],
                        person_full_name=person_full_name,
                        person_go_id=person_go_id,
                        ssn=ssn,
                        conn_string=credentials["DbConnectionString"],
                        update_response_data=case_metadata["spUpdateResponseData"],
                        update_process_status=case_metadata["spUpdateProcessStatus"],
                        process_status_params_failed=status_params_failed,
                        form_id=form_id,
                    )
                    if ppr_case_id:
                        with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
                            rpa_conn.log_event(
                                LOG_DB,
                                "INFO",
                                "Creating befordring sub-case.",
                                context=context,
                            )
                        case_id, case_title, case_rel_url = ppr_journalization.create_befordring_case(
                            case_handler=case_handler,
                            parsed_form_data=parsed_form_data,
                            os2form_webform_id=os2formwebform_id,
                            case_type=case_metadata["caseType"],
                            case_data=case_data,
                            conn_string=credentials["DbConnectionString"],
                            update_response_data=case_metadata["spUpdateResponseData"],
                            update_process_status=case_metadata["spUpdateProcessStatus"],
                            process_status_params_failed=status_params_failed,
                            form_id=form_id,
                            ppr_case_id=ppr_case_id,
                            person_full_name=person_full_name,
                            person_go_id=person_go_id,
                            person_ssn=ssn,
                        )
                except Exception as e:
                    message = "Error creating PPR case and befordring sub-case."
                    handle_error(
                        message=message,
                        case_metadata=case_metadata,
                        error=e,
                        context=context,
                        credentials=credentials,
                        form_id=form_id,
                        case_id=case_id,
                        db_env=db_env,
                        form=form,
                    )

        except Exception as e:
            message = "Error checking for existing befordring case."
            handle_error(
                message=message,
                case_metadata=case_metadata,
                error=e,
                context=context,
                credentials=credentials,
                form_id=form_id,
                case_id=case_id,
                db_env=db_env,
                form=form,
            )

    # Modtagelsesklasse: check for existing case_folder
    if os2formwebform_id == "indmeldelse_i_modtagelsesklasse":
        with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
            rpa_conn.log_event(
                LOG_DB,
                "INFO",
                "Form type is modtagelsesklasse - performing check for existing citizen case",
                context=context,
            )

        case_id, case_title, case_rel_url, filename_appendage = (
            jp.look_for_existing_modtagelsesklasse_case(
                case_handler, document_handler, ssn
            )
        )

        if case_id != "" and case_title != "" and case_rel_url != "":
            with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
                rpa_conn.log_event(
                    LOG_DB,
                    "INFO",
                    f"Existing citizen case found ({case_id}). Will not create a new case.",
                    context=context,
                )

            create_new_go_case = False

    if create_new_go_case:
        with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
            rpa_conn.log_event(
                LOG_DB,
                "INFO",
                "Creating case.",
                context=context,
            )
        try:
            case_id, case_title, case_rel_url = jp.create_case(
                case_handler=case_handler,
                parsed_form_data=parsed_form_data,
                os2form_webform_id=os2formwebform_id,
                case_type=case_metadata["caseType"],
                case_data=case_data,
                conn_string=credentials["DbConnectionString"],
                update_response_data=case_metadata["spUpdateResponseData"],
                update_process_status=case_metadata["spUpdateProcessStatus"],
                process_status_params_failed=status_params_failed,
                form_id=form_id,
                ssn=ssn,
                person_full_name=person_full_name,
                case_folder_id=case_folder_id,
            )
            with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
                rpa_conn.log_event(
                    LOG_DB,
                    "INFO",
                    f"Case created with id: {case_id}",
                    context=context,
                )
        except Exception as e:
            message = f"Error creating case: {e}"
            handle_error(
                message=message,
                case_metadata=case_metadata,
                error=e,
                context=context,
                credentials=credentials,
                form_id=form_id,
                case_id=case_id,
                db_env=db_env,
                form=form,
            )

    with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
        rpa_conn.log_event(LOG_DB, "INFO", "Journalizing file(s).", context=context)
    try:
        jp.journalize_file(
            document_handler=document_handler,
            case_id=case_id,
            case_title=case_title,
            case_rel_url=case_rel_url,
            parsed_form_data=parsed_form_data,
            os2_api_key=credentials["os2_api_key"],
            conn_string=credentials["DbConnectionString"],
            process_status_params_failed=status_params_failed,
            form_id=form_id,
            case_metadata=case_metadata,
            log_db=LOG_DB,
            context=context,
            db_env=db_env,
            filename_appendage=filename_appendage,
        )
    except Exception as e:
        message = f"Error journalizing files. {e}"
        handle_error(
            message=message,
            case_metadata=case_metadata,
            error=e,
            context=context,
            credentials=credentials,
            form_id=form_id,
            case_id=case_id,
            db_env=db_env,
            form=form,
        )

    execute_stored_procedure(
        credentials["DbConnectionString"],
        case_metadata["spUpdateProcessStatus"],
        status_params_success,
    )
    with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
        rpa_conn.log_event(
            LOG_DB,
            "INFO",
            f"Ending journalizing - {form_id = }, {form_submitted_date = }, {os2formwebform_id = }",
            context=context,
        )


def handle_error(
    message,
    case_metadata,
    error,
    context,
    credentials,
    form_id,
    case_id,
    db_env,
    form=None,
):
    """Function to log and notify on errors"""
    _, _, status_params_failed, _ = get_status_params(form_id)
    # Log
    with RPAConnection(db_env=db_env, commit=True) as rpa_conn:
        rpa_conn.log_event(
            LOG_DB,
            "ERROR",
            message,
            context=context,
        )
    # Update status
    execute_stored_procedure(
        credentials["DbConnectionString"],
        case_metadata["spUpdateProcessStatus"],
        status_params_failed,
    )
    # As long as there is no case, we allow for maximum 3 retries (except respekt_for_grænser) and do not send error email
    allow_retry = (
        not case_id
        and (form.get("attempt_count") or 0) < (MAX_FORM_RETRIES - 1)  # attempt_count = 2 means this is third try -> notify on fail
        and case_metadata["os2formwebform_id"]
        not in (
            "respekt_for_graenser",
            "respekt_for_graenser_privat",
            "indmeld_kraenkelser_af_boern",
        )
    )
    if allow_retry:
        # Raise error but don't notify
        raise Exception from error
    # Notify
    notify_stakeholders(
        case_metadata=case_metadata,
        case_id=None,
        case_title=None,
        case_rel_url=None,
        error_message=f"{message}: {error}",
        attachment_bytes=None,
        form=form,
        db_env=db_env,
    )
    raise Exception from error


def get_status_params(form_id: str):
    """
    Generates a set of status parameters for the process, based on the given form_id and JSON arguments.

    Args:
        form_id (str): The unique identifier for the current process.
        case_metadata (dict): A dictionary containing various process-related arguments, including table names.

    Returns:
        tuple: A tuple containing three dictionaries:
            - status_params_inprogress: Parameters indicating that the process is in progress.
            - status_params_success: Parameters indicating that the process completed successfully.
            - status_params_failed: Parameters indicating that the process has failed.
    """
    status_params_inprogress = {
        "Status": ("str", "InProgress"),
        "form_id": ("str", f"{form_id}"),
    }
    status_params_success = {
        "Status": ("str", "Successful"),
        "form_id": ("str", f"{form_id}"),
    }
    status_params_failed = {
        "Status": ("str", "Failed"),
        "form_id": ("str", f"{form_id}"),
    }
    status_params_manual = {
        "Status": ("str", "Manual"),
        "form_id": ("str", f"{form_id}"),
    }
    return (
        status_params_inprogress,
        status_params_success,
        status_params_failed,
        status_params_manual,
    )


def extract_ssn(os2formwebform_id, parsed_form_data):
    """
    Extracts the Social Security Number (SSN) from the parsed form data based on the provided webform ID.

    Args:
        os2formwebform_id (str): A string containing the webform ID.
        parsed_form_data (dict): A dictionary containing the parsed form data, including potential SSN fields.

    Returns:
        str or None: The extracted SSN as a string with hyphens removed,
            or None if the SSN is not present in the form data.
    """
    match os2formwebform_id:
        case (
            "indmeldelse_i_modtagelsesklasse"
            | "ansoegning_om_koersel_af_skoleel"
            | "ansoegning_om_midlertidig_koerse"
            | "application_for_enrolment_in_a_r"
        ):
            if parsed_form_data["data"].get("cpr_barnets_nummer", "") != "":
                return parsed_form_data["data"]["cpr_barnets_nummer"].replace("-", "")
            if parsed_form_data["data"].get("barnets_cpr_nummer", "") != "":
                return parsed_form_data["data"]["barnets_cpr_nummer"].replace("-", "")
            if parsed_form_data["data"].get("cpr_elevens_nummer", "") != "":
                return parsed_form_data["data"]["cpr_elevens_nummer"].replace("-", "")
            if parsed_form_data["data"].get("elevens_cpr_nummer", "") != "":
                return parsed_form_data["data"]["elevens_cpr_nummer"].replace("-", "")
            if parsed_form_data["data"].get("cpr_barnet", "") != "":
                return parsed_form_data["data"]["cpr_barnet"].replace("-", "")
            if parsed_form_data["data"].get("barnets_cpr_nummer_mitid", "") != "":
                return parsed_form_data["data"]["barnets_cpr_nummer_mitid"].replace("-", "")
            if parsed_form_data["data"].get("barnets_cpr_nummer_manuelt", "") != "":
                return parsed_form_data["data"]["barnets_cpr_nummer_manuelt"].replace("-", "")
            return None
            # TEST webform_id'er. Prod id i journalize_process.py
        case "tilmelding_til_modersmaalsunderv":
            if (
                parsed_form_data["data"]["elevens_cpr_nummer_mitid"] != ""
            ):  # Hvis cpr kommer fra MitID
                return parsed_form_data["data"]["elevens_cpr_nummer_mitid"].replace(
                    "-", ""
                )
            if (
                parsed_form_data["data"]["cpr_elevens_nummer"] != ""
            ):  # Hvis cpr er indtastet manuelt
                return parsed_form_data["data"]["cpr_elevens_nummer"].replace("-", "")
        case "anmeldelse_af_hjemmeundervisning":
            if (
                parsed_form_data["data"]["barnets_cpr_nummer_mitid"] != ""
            ):  # Hvis cpr kommer fra MitID
                return parsed_form_data["data"]["barnets_cpr_nummer_mitid"].replace(
                    "-", ""
                )
            if (
                parsed_form_data["data"]["cpr_barnets_nummer_"] != ""
            ):  # Hvis cpr er indtastet manuelt
                return parsed_form_data["data"]["cpr_barnets_nummer_"].replace("-", "")
        case "pasningstid":
            if (
                parsed_form_data["data"]["barnets_cpr_nummer"] != ""
            ):  # Hvis cpr kommer fra MitID
                return parsed_form_data["data"]["barnets_cpr_nummer"].replace("-", "")
            if (
                parsed_form_data["data"]["cpr_barnets_nummer_"] != ""
            ):  # Hvis cpr er indtastet manuelt
                return parsed_form_data["data"]["cpr_barnets_nummer_"].replace("-", "")
        case "skriv_dit_barn_paa_venteliste":
            if (
                parsed_form_data["data"]["barnets_cpr_nummer_mitid"] != ""
            ):  # Hvis cpr kommer fra MitID
                return parsed_form_data["data"]["barnets_cpr_nummer_mitid"].replace(
                    "-", ""
                )
            if parsed_form_data["data"]["cpr_barnets_nummer_"] != "":
                return parsed_form_data["data"]["cpr_barnets_nummer_"].replace("-", "")

        case "ansoegning_om_koersel_med_skoleb" | "ny_ansoegning_om_koersel_af_skol":
            if (
                parsed_form_data["data"].get("cpr_nummer_barn_mitid", "") != ""
            ):  # Hvis barnet er valgt via MitID
                return parsed_form_data["data"]["cpr_nummer_barn_mitid"].replace(
                    "-", ""
                )
            if parsed_form_data["data"].get("cpr_nummer_barn_manuelt", "") != "":
                return parsed_form_data["data"]["cpr_nummer_barn_manuelt"].replace("-", "")
            return None

        case "ny_ansoegning_om_midlertidig_koe":
            # Four CPR fields, because three kinds of applicant use this form:
            #
            #   a parent  — logs in with MitID (cpr_nummer_mitid is THEIR number),
            #               then picks the child from a dropdown
            #               (cpr_nummer_barn_mitid) or types it
            #               (cpr_nummer_barn_manuelt)
            #   a teacher — logs in and types the pupil's number
            #               (cpr_nummer_elev)
            #   the pupil — logs in themselves and fills none of the three
            #               above; cpr_nummer_mitid IS the pupil
            #
            # So any of the three child/pupil fields identifies the student
            # directly, and cpr_nummer_mitid is only the student when none of
            # them is filled. Reading cpr_nummer_mitid first would journalize a
            # parent's own CPR as the child's.
            for field in (
                "cpr_nummer_elev",
                "cpr_nummer_barn_mitid",
                "cpr_nummer_barn_manuelt",
            ):
                if parsed_form_data["data"].get(field, "") != "":
                    return parsed_form_data["data"][field].replace("-", "")

            # Nothing points at someone else, so the applicant is the student.
            if parsed_form_data["data"].get("cpr_nummer_mitid", "") != "":
                return parsed_form_data["data"]["cpr_nummer_mitid"].replace("-", "")

            return None

        case _:
            return None
