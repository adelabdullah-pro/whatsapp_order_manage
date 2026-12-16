import json
import re
import unicodedata

import httpx


PEOPLE_URL = "https://people.googleapis.com/v1/people/me/connections"
MAX_CONTACTS = 20000
MAX_PAGES = 100
MAX_PAGE_BYTES = 5 * 1024 * 1024


def canonical_phone(value: object, *, whatsapp: bool = False) -> str | None:
    if not isinstance(value, str):
        return None
    value = value.strip()
    if not whatsapp:
        if value.startswith("+"):
            value = value[1:]
        elif value.startswith("00"):
            value = value[2:]
        else:
            return None
    digits = []
    for character in value:
        if character in " -().":
            continue
        try:
            digits.append(str(unicodedata.decimal(character)))
        except (TypeError, ValueError):
            return None
    result = "".join(digits)
    if not re.fullmatch(r"[1-9][0-9]{7,14}", result):
        return None
    return result


async def fetch_google_contacts(access_token: str) -> tuple[list[dict], int]:
    contacts: dict[str, str] = {}
    ambiguous: dict[str, str] = {}
    skipped = 0
    page_token = None
    seen_tokens: set[str] = set()
    async with httpx.AsyncClient(timeout=15) as client:
        for _ in range(MAX_PAGES):
            params = {"personFields": "names,phoneNumbers", "pageSize": "1000"}
            if page_token:
                params["pageToken"] = page_token
            async with client.stream(
                "GET",
                PEOPLE_URL,
                headers={"Authorization": f"Bearer {access_token}"},
                params=params,
            ) as response:
                response.raise_for_status()
                content = bytearray()
                async for chunk in response.aiter_bytes():
                    content.extend(chunk)
                    if len(content) > MAX_PAGE_BYTES:
                        raise ValueError("Google contacts page exceeds limit")
                data = json.loads(content)
            if not isinstance(data, dict) or not isinstance(data.get("connections", []), list):
                raise ValueError("Invalid Google contacts response")
            for person in data.get("connections", []):
                if not isinstance(person, dict):
                    raise ValueError("Invalid Google contact")
                names = person.get("names", [])
                numbers = person.get("phoneNumbers", [])
                if not isinstance(names, list) or not isinstance(numbers, list):
                    raise ValueError("Invalid Google contact fields")
                name = next(
                    (entry["displayName"].strip() for entry in names
                     if isinstance(entry, dict)
                     and isinstance(entry.get("displayName"), str)
                     and entry["displayName"].strip()),
                    None,
                )
                if not name or len(name) > 200:
                    skipped += 1
                    continue
                for number in numbers:
                    if not isinstance(number, dict):
                        raise ValueError("Invalid Google contact phone")
                    phone = canonical_phone(number.get("canonicalForm"))
                    if phone is None:
                        phone = canonical_phone(number.get("value"))
                    if phone is None:
                        skipped += 1
                        continue
                    if phone in ambiguous:
                        continue
                    if phone in contacts and contacts[phone] != name:
                        ambiguous[phone] = contacts.pop(phone)
                        skipped += 1
                    else:
                        contacts[phone] = name
                    if len(contacts) + len(ambiguous) > MAX_CONTACTS:
                        raise ValueError("Google contacts exceed limit")
            page_token = data.get("nextPageToken")
            if page_token is None:
                return [
                    {"phone": phone, "display_name": name, "is_ambiguous": False}
                    for phone, name in contacts.items()
                ] + [
                    {"phone": phone, "display_name": name, "is_ambiguous": True}
                    for phone, name in ambiguous.items()
                ], skipped
            if not isinstance(page_token, str) or not page_token or page_token in seen_tokens:
                raise ValueError("Invalid Google contacts page token")
            seen_tokens.add(page_token)
    raise ValueError("Google contacts pagination exceeds limit")
