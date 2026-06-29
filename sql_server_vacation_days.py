"""
title: SQL Server Vacation Days
author: alanbraz
description: Query a SQL Server database view for the logged-in user's remaining vacation days.
requirements: pymssql
version: 0.1.0
license: MIT
"""

import re
from decimal import Decimal
from typing import Any, Optional

import pymssql
from pydantic import BaseModel, Field


class Tools:
    class Valves(BaseModel):
        server: str = Field(
            "",
            description="SQL Server host or host\\instance reachable from the Open WebUI container.",
        )
        port: int = Field(1433, description="SQL Server TCP port.")
        database: str = Field("", description="Database name.")
        username: str = Field("", description="SQL Server username.")
        password: str = Field("", description="SQL Server password.")
        view_name: str = Field(
            "dbo.vw_remaining_vacation_days",
            description="View to query, for example dbo.vw_remaining_vacation_days.",
        )
        email_column: str = Field(
            "email",
            description="Column in the view that stores the employee email.",
        )
        contract_number_column: str = Field(
            "contract_number",
            description="Column in the view that stores the employee contract number.",
        )
        remaining_days_column: str = Field(
            "remaining_vacation_days",
            description="Column in the view that stores remaining vacation days.",
        )
        employee_name_column: str = Field(
            "",
            description="Optional column in the view that stores the employee display name.",
        )
        timeout_seconds: int = Field(10, description="SQL query timeout in seconds.")
        login_timeout_seconds: int = Field(
            10, description="SQL Server login timeout in seconds."
        )

    def __init__(self):
        self.valves = self.Valves()

    def _quote_identifier(self, identifier: str) -> str:
        parts = [part.strip() for part in identifier.split(".") if part.strip()]
        if not parts:
            raise ValueError("Identifier cannot be empty.")

        for part in parts:
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", part):
                raise ValueError(
                    f"Invalid SQL identifier '{identifier}'. Use simple schema/table/column names only."
                )

        return ".".join(f"[{part}]" for part in parts)

    def _require_valve(self, name: str) -> str:
        value = getattr(self.valves, name, "")
        if not value:
            raise ValueError(f"Missing required valve: {name}.")
        return value

    def _format_value(self, value: Any) -> str:
        if isinstance(value, Decimal):
            return format(value.normalize(), "f")
        return str(value)

    def _get_user_email(self, user: Optional[dict]) -> Optional[str]:
        if not user:
            return None

        email = user.get("email")
        if email:
            return str(email).strip().lower()

        return None

    async def get_remaining_vacation_days(
        self,
        contract_number: Optional[str] = None,
        __user__: Optional[dict] = None,
    ) -> str:
        """
        Gets remaining vacation days. If contract_number is provided, searches by
        contract number; otherwise searches by the currently logged-in user's email.

        :param contract_number: Optional employee contract number to search for.
        """
        email = self._get_user_email(__user__)
        normalized_contract_number = (
            str(contract_number).strip() if contract_number else ""
        )

        if not normalized_contract_number and not email:
            return "I could not identify the logged-in user's email address."

        try:
            server = self._require_valve("server")
            database = self._require_valve("database")
            username = self._require_valve("username")
            password = self._require_valve("password")

            view_name = self._quote_identifier(self.valves.view_name)
            email_column = self._quote_identifier(self.valves.email_column)
            contract_number_column = self._quote_identifier(
                self.valves.contract_number_column
            )
            remaining_days_column = self._quote_identifier(
                self.valves.remaining_days_column
            )

            select_columns = [f"{remaining_days_column} AS remaining_days"]
            if self.valves.employee_name_column:
                employee_name_column = self._quote_identifier(
                    self.valves.employee_name_column
                )
                select_columns.append(f"{employee_name_column} AS employee_name")

            if normalized_contract_number:
                query = f"""
                    SELECT TOP 1 {", ".join(select_columns)}
                    FROM {view_name}
                    WHERE {contract_number_column} = %s
                """
                query_param = normalized_contract_number
                lookup_description = f"contract number {normalized_contract_number}"
            else:
                query = f"""
                    SELECT TOP 1 {", ".join(select_columns)}
                    FROM {view_name}
                    WHERE LOWER({email_column}) = LOWER(%s)
                """
                query_param = email
                lookup_description = email

            with pymssql.connect(
                server=server,
                port=self.valves.port,
                user=username,
                password=password,
                database=database,
                timeout=self.valves.timeout_seconds,
                login_timeout=self.valves.login_timeout_seconds,
                as_dict=True,
            ) as connection:
                with connection.cursor() as cursor:
                    cursor.execute(query, (query_param,))
                    row = cursor.fetchone()

            if not row:
                return f"No vacation balance was found for {lookup_description}."

            remaining_days = self._format_value(row["remaining_days"])
            employee_name = row.get("employee_name")
            if employee_name:
                return f"{employee_name} has {remaining_days} remaining vacation day(s)."

            return f"{lookup_description} has {remaining_days} remaining vacation day(s)."

        except ValueError as error:
            return f"Configuration error: {error}"
        except pymssql.Error as error:
            return f"SQL Server error while checking vacation days: {error}"
        except Exception as error:
            return f"Unexpected error while checking vacation days: {error}"
