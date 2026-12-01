import json
import os
import re
import sys
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

API_BASE = 'https://test.ooobs.ru/api/v3'
EMAIL = re.compile(r'[^\s@]+@[^\s@]+\.[^\s@]+')
PHONE = re.compile(r'\+?[0-9\s().-]+')
SOURCE_ORDER = ('crm', 'erp')
MIN_CLIENT_AMOUNT = Decimal('200')


def normalize_phone(value):
    if not value or not PHONE.fullmatch(value.strip()):
        return ''
    value = value.strip()
    digits = re.sub(r'\D', '', value)
    if len(digits) == 11 and (digits[0] == '7' or (digits[0] == '8' and not value.startswith('+'))):
        return '+7' + digits[1:]
    if len(digits) == 10 and not value.startswith('+'):
        return '+7' + digits
    return ''


def normalize_email(value):
    email = (value or '').strip().lower()
    return email if EMAIL.fullmatch(email) else ''


def normalize_record(source, item):
    if source == 'crm':
        if item.get('status') == 'spam':
            return None
        name, amount, updated = item['name'], item['amount'], item['updated_at']
        phones, emails = [item.get('phone')], [item.get('email')]
    else:
        name, amount, updated = item['full_name'], item['balance'], item['changed']
        contacts = item.get('contacts') or {}
        phones, emails = contacts.get('phones') or [], contacts.get('emails') or []

    keys = {('phone', phone) for value in phones if (phone := normalize_phone(value))}
    keys.update(('email', email) for value in emails if (email := normalize_email(value)))
    if not keys:
        return None

    updated = datetime.fromisoformat(updated.replace('Z', '+00:00'))
    if updated.tzinfo is None:
        updated = updated.replace(tzinfo=timezone.utc)
    return name, Decimal(str(amount)), updated, source, keys


class Components:
    def __init__(self, size):
        self.parents = list(range(size))

    def find(self, item):
        while self.parents[item] != item:
            self.parents[item] = self.parents[self.parents[item]]
            item = self.parents[item]
        return item

    def connect(self, indexes):
        root = self.find(indexes[0])
        for index in indexes[1:]:
            self.parents[self.find(index)] = root


def merge_clients(data):
    records = []
    indexes_by_contact = defaultdict(list)
    dropped = 0
    for source in SOURCE_ORDER:
        for item in data[source]:
            record = normalize_record(source, item)
            if record is None:
                dropped += 1
                continue
            for key in record[4]:
                indexes_by_contact[key].append(len(records))
            records.append(record)

    components = Components(len(records))
    frequent_contacts = {}
    for key, indexes in indexes_by_contact.items():
        if len(indexes) < 3:
            components.connect(indexes)
        else:
            frequent_contacts[key] = indexes

    # Repeated copies of one customer do not by themselves make a contact shared.
    shared = {
        key for key, indexes in frequent_contacts.items()
        if len({components.find(index) for index in indexes}) >= 3
    }
    for key, indexes in frequent_contacts.items():
        if key not in shared:
            components.connect(indexes)

    groups = defaultdict(list)
    for index, record in enumerate(records):
        groups[components.find(index)].append(record)

    clients = []
    for group in groups.values():
        total = sum((record[1] for record in group), Decimal(0))
        if total < MIN_CLIENT_AMOUNT:
            continue
        name = max(group, key=lambda record: record[2])[0]
        keys = set().union(*(record[4] for record in group)) - shared
        sources = {record[3] for record in group}
        clients.append({
            'name': name,
            'phones': sorted(value for kind, value in keys if kind == 'phone'),
            'emails': sorted(value for kind, value in keys if kind == 'email'),
            'amount': int(total) if total == total.to_integral_value() else float(total),
            'sources': [source for source in SOURCE_ORDER if source in sources],
        })

    clients.sort(key=lambda client: (client['name'].casefold(), client['phones'], client['emails']))
    return {
        'clients': clients,
        'stats': {
            'crm_fetched': len(data['crm']),
            'erp_fetched': len(data['erp']),
            'records_dropped': dropped,
            'duplicates_merged': len(records) - len(groups),
            'unique_clients': len(clients),
        },
    }, sorted(value for _, value in shared)


def request_page(source, page, token):
    request = Request(f'{API_BASE}/{source}?page={page}', headers={'X-Auth-Token': token})
    with urlopen(request, timeout=6) as response:
        payload = json.load(response, parse_float=Decimal)
    if payload['page'] != page:
        raise ValueError(f'Unexpected page number for {source}')
    return payload


def fetch_source(source, token):
    first = request_page(source, 1, token)
    items = list(first['items'])
    for page in range(2, first['total_pages'] + 1):
        items.extend(request_page(source, page, token)['items'])
    if len(items) != first['total']:
        raise ValueError(f'Unexpected record count for {source}')
    return items


def run_sync():
    token = os.environ['OOOBS_TOKEN']
    with ThreadPoolExecutor(max_workers=len(SOURCE_ORDER)) as pool:
        futures = {source: pool.submit(fetch_source, source, token) for source in SOURCE_ORDER}
        data = {source: future.result() for source, future in futures.items()}
    return merge_clients(data)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        route = urlsplit(self.path).path
        if route == '/health':
            self.send_json(200, {'status': 'ok'})
        elif route in ('/', '/api/clients'):
            try:
                result, _ = run_sync()
                self.send_json(200, result)
            except (KeyError, TypeError, ValueError, HTTPError, URLError, TimeoutError) as error:
                print(f'Sync failed: {type(error).__name__}', file=sys.stderr)
                self.send_json(502, {'error': 'Unable to load the source data'})
        else:
            self.send_json(404, {'error': 'Not found'})

    def send_json(self, status, payload):
        body = json.dumps(payload, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(body)


if __name__ == '__main__':
    if '--check' in sys.argv:
        result, shared_contacts = run_sync()
        print(json.dumps({'stats': result['stats'], 'shared_contacts': shared_contacts}, ensure_ascii=False))
    else:
        address = os.getenv('HOST', '0.0.0.0')
        port = int(os.getenv('PORT', '8080'))
        ThreadingHTTPServer((address, port), Handler).serve_forever()
