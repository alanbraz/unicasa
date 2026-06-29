"""
title: Langfuse Filter Pipeline for v3
author: open-webui
date: 2025-07-31
version: 0.0.1
license: MIT
description: A filter pipeline that uses Langfuse v3.
requirements: langfuse>=3.0.0
"""

from typing import List, Optional
import os
import uuid
import json


from utils.pipelines.main import get_last_assistant_message
from pydantic import BaseModel
from langfuse import Langfuse


def get_last_assistant_message_obj(messages: List[dict]) -> dict:
    """Retrieve the last assistant message from the message list."""
    for message in reversed(messages):
        if message["role"] == "assistant":
            return message
    return {}


class Pipeline:
    class Valves(BaseModel):
        pipelines: List[str] = []
        priority: int = 0
        secret_key: str
        public_key: str
        host: str
        # New valve that controls whether task names are added as tags:
        insert_tags: bool = True
        # New valve that controls whether to use model name instead of model ID for generation
        use_model_name_instead_of_id_for_generation: bool = False
        debug: bool = False

    def __init__(self):
        self.type = "filter"
        self.name = "Langfuse Filter"

        self.valves = self.Valves(
            **{
                "pipelines": ["*"],
                "secret_key": os.getenv("LANGFUSE_SECRET_KEY", "your-secret-key-here"),
                "public_key": os.getenv("LANGFUSE_PUBLIC_KEY", "your-public-key-here"),
                "host": os.getenv("LANGFUSE_HOST", "https://cloud.langfuse.com"),
                "use_model_name_instead_of_id_for_generation": os.getenv("USE_MODEL_NAME", "false").lower() == "true",
                "debug": os.getenv("DEBUG_MODE", "false").lower() == "true",
            }
        )

        self.langfuse = None
        self.chat_traces = {}
        self.suppressed_logs = set()
        # Dictionary to store model names for each chat
        self.model_names = {}
        self.user_emails = {}
        self.trace_ids = {}

    def log(self, message: str, suppress_repeats: bool = False):
        if self.valves.debug:
            if suppress_repeats:
                if message in self.suppressed_logs:
                    return
                self.suppressed_logs.add(message)
            print(f"[DEBUG] {message}")

    async def on_startup(self):
        self.log(f"on_startup triggered for {__name__}")
        self.set_langfuse()

    async def on_shutdown(self):
        self.log(f"on_shutdown triggered for {__name__}")
        if self.langfuse:
            try:
                # End all active traces
                for chat_id, trace in self.chat_traces.items():
                    try:
                        if hasattr(trace, "end"):
                            trace.end()
                            self.log(f"Ended trace for chat_id: {chat_id}")
                    except Exception as e:
                        self.log(f"Failed to end trace for {chat_id}: {e}")

                self.chat_traces.clear()
                self.langfuse.flush()
                self.log("Langfuse data flushed on shutdown")
            except Exception as e:
                self.log(f"Failed to flush Langfuse data: {e}")

    async def on_valves_updated(self):
        self.log("Valves updated, resetting Langfuse client.")
        self.set_langfuse()

    def set_langfuse(self):
        try:
            self.log(f"Initializing Langfuse with host: {self.valves.host}")
            self.log(
                f"Secret key set: {'Yes' if self.valves.secret_key and self.valves.secret_key != 'your-secret-key-here' else 'No'}"
            )
            self.log(
                f"Public key set: {'Yes' if self.valves.public_key and self.valves.public_key != 'your-public-key-here' else 'No'}"
            )

            # Initialize Langfuse client for v3.2.1
            self.langfuse = Langfuse(
                secret_key=self.valves.secret_key,
                public_key=self.valves.public_key,
                host=self.valves.host,
                debug=self.valves.debug,
            )

            # Test authentication
            try:
                self.langfuse.auth_check()
                self.log(
                    f"Langfuse client initialized and authenticated successfully. Connected to host: {self.valves.host}")

            except Exception as e:
                self.log(f"Auth check failed: {e}")
                self.log(f"Failed host: {self.valves.host}")
                self.langfuse = None
                return

        except Exception as auth_error:
            if (
                "401" in str(auth_error)
                or "unauthorized" in str(auth_error).lower()
                or "credentials" in str(auth_error).lower()
            ):
                self.log(f"Langfuse credentials incorrect: {auth_error}")
                self.langfuse = None
                return
        except Exception as e:
            self.log(f"Langfuse initialization error: {e}")
            self.langfuse = None

    def _build_tags(self, task_name: str) -> list:
        """
        Builds a list of tags based on valve settings, ensuring we always add
        'open-webui' and skip user_response / llm_response from becoming tags themselves.
        """
        tags_list = []
        if self.valves.insert_tags:
            # Always add 'open-webui'
            tags_list.append("open-webui")
            # Add the task_name if it's not one of the excluded defaults
            if task_name not in ["user_response", "llm_response"]:
                tags_list.append(task_name)
        return tags_list

    def _get_value(self, source, key: str):
        if not source:
            return None

        if isinstance(source, dict):
            return source.get(key)

        return getattr(source, key, None)

    def _get_user_email(
        self, body: dict, metadata: dict, user: Optional[dict] = None
    ) -> Optional[str]:
        candidates = [
            user,
            metadata.get("user") if isinstance(metadata, dict) else None,
            metadata.get("__user__") if isinstance(metadata, dict) else None,
            body.get("user") if isinstance(body, dict) else None,
            body.get("__user__") if isinstance(body, dict) else None,
        ]

        for candidate in candidates:
            email = self._get_value(candidate, "email")
            if email:
                return str(email)

        return None

    def _get_open_webui_user_id(self, user: Optional[dict] = None) -> Optional[str]:
        user_id = self._get_value(user, "id")
        return str(user_id) if user_id else None

    def _get_langfuse_user_id(
        self, body: dict, metadata: dict, user: Optional[dict] = None
    ) -> str:
        user_email = self._get_user_email(body, metadata, user)
        if user_email:
            return user_email[:200]

        for source in (user, metadata.get("user"), metadata.get("__user__")):
            for key in ("id", "name"):
                value = self._get_value(source, key)
                if value:
                    return str(value)[:200]

        return "anonymous"

    def _get_session_id(self, body: dict, metadata: dict) -> str:
        session_id = (
            metadata.get("chat_id")
            or metadata.get("session_id")
            or body.get("chat_id")
            or body.get("session_id")
        )

        if not session_id or session_id == "local":
            session_id = metadata.get("session_id") or body.get("session_id")

        if not session_id:
            session_id = str(uuid.uuid4())

        return str(session_id)[:200]

    def _get_trace_id(self, session_id: str, body: dict) -> Optional[str]:
        if session_id not in self.trace_ids:
            messages_count = len(body.get("messages", []))
            seed = f"open-webui:{session_id}:{messages_count}"

            if hasattr(self.langfuse, "create_trace_id"):
                self.trace_ids[session_id] = self.langfuse.create_trace_id(seed=seed)
            else:
                self.trace_ids[session_id] = None

        return self.trace_ids[session_id]

    def _trace_context(self, session_id: str, body: dict) -> Optional[dict]:
        trace_id = self._get_trace_id(session_id, body)
        return {"trace_id": trace_id} if trace_id else None

    def _update_current_trace(
        self,
        *,
        user_id: str,
        session_id: str,
        tags: list,
        metadata: dict,
        trace_name: str,
        input=None,
        output=None,
    ):
        if hasattr(self.langfuse, "update_current_trace"):
            self.langfuse.update_current_trace(
                name=trace_name[:200],
                user_id=user_id,
                session_id=session_id,
                tags=tags if tags else None,
                metadata={
                    **metadata,
                    "interface": "open-webui",
                },
                input=input,
                output=output,
            )

    def _start_current_span(self, **kwargs):
        if hasattr(self.langfuse, "start_as_current_observation"):
            return self.langfuse.start_as_current_observation(as_type="span", **kwargs)

        return self.langfuse.start_as_current_span(**kwargs)

    def _start_current_generation(self, **kwargs):
        if hasattr(self.langfuse, "start_as_current_observation"):
            return self.langfuse.start_as_current_observation(
                as_type="generation", **kwargs
            )

        return self.langfuse.start_as_current_generation(**kwargs)

    def _set_trace_io(self, span, *, input=None, output=None):
        if hasattr(self.langfuse, "set_current_trace_io"):
            self.langfuse.set_current_trace_io(input=input, output=output)
        elif hasattr(span, "update_trace"):
            span.update_trace(input=input, output=output)

    async def inlet(self, body: dict, user: Optional[dict] = None) -> dict:
        self.log("Langfuse Filter INLET called")

        # Check Langfuse client status
        if not self.langfuse:
            self.log("[WARNING] Langfuse client not initialized - Skipped")
            return body

        self.log(f"Inlet function called with body: {body} and user: {user}")

        metadata = body.get("metadata", {})
        chat_id = self._get_session_id(body, metadata)

        metadata["chat_id"] = chat_id
        metadata["session_id"] = chat_id
        body["metadata"] = metadata

        # Extract and store both model name and ID if available
        model_info = metadata.get("model", {})
        model_id = body.get("model")
        
        # Store model information for this chat
        if chat_id not in self.model_names:
            self.model_names[chat_id] = {"id": model_id}
        else:
            self.model_names[chat_id]["id"] = model_id
            
        if isinstance(model_info, dict) and "name" in model_info:
            self.model_names[chat_id]["name"] = model_info["name"]
            self.log(f"Stored model info - name: '{model_info['name']}', id: '{model_id}' for chat_id: {chat_id}")

        required_keys = ["model", "messages"]
        missing_keys = [key for key in required_keys if key not in body]
        if missing_keys:
            error_message = f"Error: Missing keys in the request body: {', '.join(missing_keys)}"
            self.log(error_message)
            raise ValueError(error_message)

        user_email = self._get_user_email(body, metadata, user)
        if user_email:
            self.user_emails[chat_id] = user_email
        else:
            user_email = self.user_emails.get(chat_id)
        open_webui_user_id = self._get_open_webui_user_id(user)
        langfuse_user_id = self._get_langfuse_user_id(body, metadata, user)
        # Defaulting to 'user_response' if no task is provided
        task_name = metadata.get("task", "user_response")

        # Build tags
        tags_list = self._build_tags(task_name)

        trace_metadata = {
            **metadata,
            "user_id": langfuse_user_id,
            "user_email": user_email,
            "open_webui_user_id": open_webui_user_id,
            "session_id": chat_id,
            "interface": "open-webui",
        }
        trace_context = self._trace_context(chat_id, body)
        self.chat_traces[chat_id] = trace_context

        try:
            with self._start_current_span(
                name=f"chat:{chat_id}",
                input=body,
                metadata=trace_metadata,
                trace_context=trace_context,
            ) as trace:
                self._update_current_trace(
                    user_id=langfuse_user_id,
                    session_id=chat_id,
                    tags=tags_list,
                    metadata=trace_metadata,
                    trace_name=f"chat:{chat_id}",
                    input=body,
                )
                self._set_trace_io(trace, input=body)
                self.log(f"Successfully registered trace for chat_id: {chat_id}")
        except Exception as e:
            self.log(f"Failed to create trace: {e}")
            return body

        # Update metadata with type
        metadata["type"] = task_name
        metadata["interface"] = "open-webui"

        # Log user input as event
        try:
            # Create complete event metadata
            event_metadata = {
                **metadata,
                "type": "user_input",
                "interface": "open-webui",
                "user_id": langfuse_user_id,
                "user_email": user_email,
                "open_webui_user_id": open_webui_user_id,
                "session_id": chat_id,
                "event_id": str(uuid.uuid4()),
            }

            with self._start_current_span(
                name=f"user_input:{str(uuid.uuid4())}",
                metadata=event_metadata,
                input=body["messages"],
                trace_context=trace_context,
            ):
                self._update_current_trace(
                    user_id=langfuse_user_id,
                    session_id=chat_id,
                    tags=tags_list,
                    metadata=event_metadata,
                    trace_name=f"chat:{chat_id}",
                )
            self.log(f"User input event logged for chat_id: {chat_id}")
        except Exception as e:
            self.log(f"Failed to log user input event: {e}")

        return body

    async def outlet(self, body: dict, user: Optional[dict] = None) -> dict:
        self.log("Langfuse Filter OUTLET called")

        # Check Langfuse client status
        if not self.langfuse:
            self.log("[WARNING] Langfuse client not initialized - Skipped")
            return body

        self.log(f"Outlet function called with body: {body}")

        metadata = body.get("metadata", {})
        chat_id = self._get_session_id(body, metadata)
        metadata["chat_id"] = chat_id
        metadata["session_id"] = chat_id
        body["metadata"] = metadata

        user_email = self._get_user_email(body, metadata, user)
        if user_email:
            self.user_emails[chat_id] = user_email
        else:
            user_email = self.user_emails.get(chat_id)
        open_webui_user_id = self._get_open_webui_user_id(user)
        langfuse_user_id = self._get_langfuse_user_id(body, metadata, user)
        # Defaulting to 'llm_response' if no task is provided
        task_name = metadata.get("task", "llm_response")

        # Build tags
        tags_list = self._build_tags(task_name)

        trace_context = self.chat_traces.get(chat_id) or self._trace_context(chat_id, body)
        self.chat_traces[chat_id] = trace_context

        assistant_message = get_last_assistant_message(body["messages"])
        assistant_message_obj = get_last_assistant_message_obj(body["messages"])

        usage = None
        if assistant_message_obj:
            info = assistant_message_obj.get("usage", {})
            if isinstance(info, dict):
                input_tokens = info.get("prompt_eval_count") or info.get("prompt_tokens")
                output_tokens = info.get("eval_count") or info.get("completion_tokens")
                if input_tokens is not None and output_tokens is not None:
                    usage = {
                        "input": input_tokens,
                        "output": output_tokens,
                        "unit": "TOKENS",
                    }
                    self.log(f"Usage data extracted: {usage}")

        # Update the trace with complete output information
        metadata["type"] = task_name
        metadata["interface"] = "open-webui"
        
        # Create complete trace metadata with all information
        complete_trace_metadata = {
            **metadata,
            "user_id": langfuse_user_id,
            "user_email": user_email,
            "open_webui_user_id": open_webui_user_id,
            "session_id": chat_id,
            "interface": "open-webui",
            "task": task_name,
        }

        # Outlet: Always create LLM generation (this is the LLM response)
        # Determine which model value to use based on the use_model_name valve
        model_id = self.model_names.get(chat_id, {}).get("id", body.get("model"))
        model_name = self.model_names.get(chat_id, {}).get("name", "unknown")

        # Pick primary model identifier based on valve setting
        model_value = (
            model_name
            if self.valves.use_model_name_instead_of_id_for_generation
            else model_id
        )

        # Add both values to metadata regardless of valve setting
        metadata["model_id"] = model_id
        metadata["model_name"] = model_name

        # Create LLM generation for the response
        try:
            # Create complete generation metadata
            generation_metadata = {
                **complete_trace_metadata,
                "type": "llm_response",
                "model_id": model_id,
                "model_name": model_name,
                "generation_id": str(uuid.uuid4()),
            }
            
            with self._start_current_generation(
                name=f"llm_response:{str(uuid.uuid4())}",
                model=model_value,
                input=body["messages"],
                output=assistant_message,
                metadata=generation_metadata,
                trace_context=trace_context,
            ) as generation:
                self._update_current_trace(
                    user_id=langfuse_user_id,
                    session_id=chat_id,
                    tags=tags_list,
                    metadata=generation_metadata,
                    trace_name=f"chat:{chat_id}",
                    output=assistant_message,
                )
                self._set_trace_io(generation, output=assistant_message)

                # Update with usage if available
                if usage:
                    generation.update(usage=usage)

            self.log(f"LLM generation completed for chat_id: {chat_id}")
        except Exception as e:
            self.log(f"Failed to create LLM generation: {e}")

        # Flush data to Langfuse
        try:
            if self.langfuse:
                self.langfuse.flush()
                self.log("Langfuse data flushed")
        except Exception as e:
            self.log(f"Failed to flush Langfuse data: {e}")

        return body
