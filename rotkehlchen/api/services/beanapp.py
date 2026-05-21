from __future__ import annotations

from binascii import hexlify
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from http import HTTPStatus
import os
import requests
from uuid import uuid4
from typing import TYPE_CHECKING, Any

import gevent
from eth_utils import to_checksum_address

from rotkehlchen.api.services.transactions import TransactionsService
from rotkehlchen.assets.asset import Asset
from rotkehlchen.chain.accounts import SingleBlockchainAccountData
from rotkehlchen.chain.evm.types import EvmAccount
from rotkehlchen.db.evmtx import DBEvmTx
from rotkehlchen.db.filtering import EvmTransactionsFilterQuery
from rotkehlchen.errors.asset import UnknownAsset, WrongAssetType
from rotkehlchen.errors.misc import AlreadyExists, InputError, RemoteError, TagConstraintError
from rotkehlchen.errors.serialization import DeserializationError
from rotkehlchen.types import Location, SupportedBlockchain, Timestamp, deserialize_evm_tx_hash
from rotkehlchen.utils.misc import ts_now

if TYPE_CHECKING:
    from rotkehlchen.db.drivers.gevent import DBCursor
    from rotkehlchen.rotkehlchen import Rotkehlchen


CHAIN_TO_BLOCKCHAIN = {
    'ethereum': SupportedBlockchain.ETHEREUM,
    'base': SupportedBlockchain.BASE,
    'arbitrum': SupportedBlockchain.ARBITRUM_ONE,
    'arbitrum_one': SupportedBlockchain.ARBITRUM_ONE,
    'optimism': SupportedBlockchain.OPTIMISM,
    'polygon': SupportedBlockchain.POLYGON_POS,
    'polygon_pos': SupportedBlockchain.POLYGON_POS,
    'bsc': SupportedBlockchain.BINANCE_SC,
    'binance_sc': SupportedBlockchain.BINANCE_SC,
    'gnosis': SupportedBlockchain.GNOSIS,
    'scroll': SupportedBlockchain.SCROLL,
}


BLOCKSCOUT_V2_BASE_URLS = {
    SupportedBlockchain.BASE: 'https://base.blockscout.com',
    SupportedBlockchain.OPTIMISM: 'https://optimism.blockscout.com',
    SupportedBlockchain.ARBITRUM_ONE: 'https://arbitrum.blockscout.com',
    SupportedBlockchain.POLYGON_POS: 'https://polygon.blockscout.com',
    SupportedBlockchain.BINANCE_SC: 'https://bsc.blockscout.com',
}


@dataclass(frozen=True)
class BeanappWalletRequest:
    chain: str
    address: str
    label: str | None
    limit: int
    sync: bool
    from_timestamp: Timestamp


@dataclass(frozen=True)
class BeanappExchangeRequest:
    exchange_id: str
    exchange_name: str | None
    label: str | None
    limit: int
    sync: bool
    from_timestamp: Timestamp


@dataclass
class BeanappSyncJob:
    job_id: str
    status: str
    request: BeanappWalletRequest | BeanappExchangeRequest
    started_at: str
    completed_at: str | None = None
    progress: str = 'queued'
    result: dict[str, Any] | None = None
    error: str | None = None

    def serialize(self) -> dict[str, Any]:
        return {
            'job_id': self.job_id,
            'status': self.status,
            'started_at': self.started_at,
            'completed_at': self.completed_at,
            'progress': self.progress,
            'result': self.result,
            'error': self.error,
        }


_SYNC_JOBS: dict[str, BeanappSyncJob] = {}


class BeanappWalletEventsService:
    def __init__(self, rotkehlchen: 'Rotkehlchen') -> None:
        self.rotkehlchen = rotkehlchen

    def wallet_events(self, request: BeanappWalletRequest) -> dict[str, Any]:
        blockchain = _blockchain(request.chain)
        address = to_checksum_address(request.address)
        warnings: list[str] = []

        if request.sync:
            warnings.extend(self._sync_wallet(
                blockchain=blockchain,
                address=address,
                label=request.label,
                limit=request.limit,
                from_timestamp=request.from_timestamp,
            ))

        events = self._events_for(blockchain=blockchain, address=address, limit=request.limit)
        return _ok_result({
            'events': events,
            'warnings': warnings,
            'chain': request.chain,
            'address': address,
        })

    def start_wallet_sync(self, request: BeanappWalletRequest) -> dict[str, Any]:
        job = BeanappSyncJob(
            job_id=f'beanapp_{uuid4().hex}',
            status='queued',
            request=request,
            started_at=_utc_now(),
        )
        _SYNC_JOBS[job.job_id] = job
        gevent.spawn(self._run_wallet_sync_job, job)
        return _ok_result(job.serialize(), status_code=HTTPStatus.ACCEPTED)

    def wallet_sync_status(self, job_id: str) -> dict[str, Any]:
        job = _SYNC_JOBS.get(job_id)
        if job is None:
            return {
                'result': None,
                'message': f'Unknown Beanapp sync job {job_id}',
                'status_code': HTTPStatus.NOT_FOUND,
            }
        return _ok_result(job.serialize())

    def _run_wallet_sync_job(self, job: BeanappSyncJob) -> None:
        job.status = 'running'
        job.progress = 'syncing wallet transactions'
        try:
            request = job.request
            blockchain = _blockchain(request.chain)
            address = to_checksum_address(request.address)
            warnings = self._sync_wallet(
                blockchain=blockchain,
                address=address,
                label=request.label,
                limit=request.limit,
                from_timestamp=request.from_timestamp,
                job=job,
            )
            job.progress = 'loading normalized events'
            events = self._events_for(blockchain=blockchain, address=address, limit=request.limit)
            job.result = {
                'events': events,
                'warnings': warnings,
                'chain': request.chain,
                'address': address,
            }
            job.status = 'succeeded'
            job.progress = 'complete'
        except Exception as exc:
            job.status = 'failed'
            job.error = f'{type(exc).__name__}: {exc!s}'
            job.progress = 'failed'
        finally:
            job.completed_at = _utc_now()

    def _sync_wallet(
        self,
        *,
        blockchain: SupportedBlockchain,
        address: str,
        label: str | None,
        limit: int,
        from_timestamp: Timestamp,
        job: BeanappSyncJob | None = None,
    ) -> list[str]:
        warnings: list[str] = []
        if from_timestamp > Timestamp(0):
            warnings.append(f'rotki sync limited to events since timestamp {from_timestamp}')
        self._ensure_account(blockchain=blockchain, address=address, label=label)
        if blockchain in BLOCKSCOUT_V2_BASE_URLS:
            warnings.append('rotki address-range scanner skipped; seeding wallet hashes')
        else:
            try:
                self.rotkehlchen.chains_aggregator.get_chain_manager(
                    blockchain=blockchain,
                ).query_transactions(
                    addresses=[address],
                    from_timestamp=from_timestamp,
                    to_timestamp=Timestamp(ts_now()),
                )
            except (InputError, RemoteError, TagConstraintError, AttributeError) as exc:
                warnings.append(f'transaction query: {type(exc).__name__}: {exc!s}')

        tx_hashes = _evm_transaction_hashes(
            rotkehlchen=self.rotkehlchen,
            blockchain=blockchain,
            address=address,
            limit=max(limit * 4, limit),
        )
        if blockchain in BLOCKSCOUT_V2_BASE_URLS:
            seed_hashes, seed_warnings = self._seed_evm_transactions_from_blockscout_v2(
                blockchain=blockchain,
                address=address,
                limit=max(limit * 4, limit),
                from_timestamp=from_timestamp,
            )
            warnings.extend(seed_warnings)
            tx_hashes = _unique_tx_hashes([*seed_hashes, *tx_hashes])
        elif len(tx_hashes) == 0:
            seed_hashes, seed_warnings = self._seed_evm_transactions_from_blockscout_v2(
                blockchain=blockchain,
                address=address,
                limit=max(limit * 4, limit),
                from_timestamp=from_timestamp,
            )
            warnings.extend(seed_warnings)
            tx_hashes = seed_hashes or _evm_transaction_hashes(
                rotkehlchen=self.rotkehlchen,
                blockchain=blockchain,
                address=address,
                limit=max(limit * 4, limit),
            )
        if len(tx_hashes) == 0:
            warnings.append(
                f'rotki did not discover raw {blockchain.serialize()} transactions for this address',
            )

        if job is not None:
            job.progress = 'decoding wallet transactions'
        try:
            warnings.append(f'rotki decoding {len(tx_hashes)} wallet transaction hash(es)')
            if len(tx_hashes) != 0 and blockchain.is_evm():
                self.rotkehlchen.chains_aggregator.get_chain_manager(
                    blockchain=blockchain,
                ).transactions_decoder.decode_transaction_hashes(
                    ignore_cache=True,
                    tx_hashes=tx_hashes,
                )
            else:
                response = TransactionsService(self.rotkehlchen).decode_given_transactions(
                    chain=blockchain,
                    tx_refs=tx_hashes,
                    delete_custom=False,
                )
                if response.get('message'):
                    warnings.append(f"decode: {response['message']}")
        except (DeserializationError, InputError, RemoteError, AttributeError) as exc:
            warnings.append(f'decode: {type(exc).__name__}: {exc!s}')
        return warnings

    def _seed_evm_transactions_from_blockscout_v2(
        self,
        *,
        blockchain: SupportedBlockchain,
        address: str,
        limit: int,
        from_timestamp: Timestamp,
    ) -> tuple[list[Any], list[str]]:
        warnings: list[str] = []
        if not blockchain.is_evm():
            return [], warnings
        base_url = BLOCKSCOUT_V2_BASE_URLS.get(blockchain)
        if base_url is None:
            return [], [f'blockscout v2 seed not configured for {blockchain.serialize()}']

        chain_manager = self.rotkehlchen.chains_aggregator.get_chain_manager(blockchain=blockchain)
        tx_hashes: list[Any] = []
        next_page_params: dict[str, Any] | None = None
        while len(tx_hashes) < limit:
            try:
                response = requests.get(
                    f'{base_url}/api/v2/addresses/{address}/transactions',
                    params=next_page_params or {},
                    headers={'User-Agent': 'beanapp-rotki-sidecar/1.0'},
                    timeout=30,
                )
                response.raise_for_status()
                payload = response.json()
                items = payload.get('items') or []
            except (requests.RequestException, ValueError, AttributeError) as exc:
                return tx_hashes, [*warnings, f'blockscout v2 seed: {type(exc).__name__}: {exc!s}']

            for item in items:
                if len(tx_hashes) >= limit:
                    break
                if not isinstance(item, dict):
                    continue
                if from_timestamp > Timestamp(0) and not _item_after_timestamp(item, from_timestamp):
                    continue
                raw_hash = str(item.get('hash') or '').strip()
                if not raw_hash:
                    continue
                try:
                    tx_hash = deserialize_evm_tx_hash(raw_hash)
                    try:
                        chain_manager.transactions.add_transaction_by_hash(
                            tx_hash=tx_hash,
                            associated_address=address,
                        )
                    except AlreadyExists:
                        pass
                    tx_hashes.append(tx_hash)
                except (DeserializationError, InputError, RemoteError, KeyError) as exc:
                    warnings.append(f'blockscout v2 seed {raw_hash}: {type(exc).__name__}: {exc!s}')

            next_page_params = payload.get('next_page_params')
            if not next_page_params:
                break

        warnings.append(f'blockscout v2 seeded {len(tx_hashes)} transaction hash(es)')
        return tx_hashes, warnings

    def _events_for(
        self,
        *,
        blockchain: SupportedBlockchain,
        address: str,
        limit: int,
    ) -> list[dict[str, Any]]:
        with self.rotkehlchen.data.db.conn.read_ctx() as cursor:
            return _query_wallet_events(
                cursor=cursor,
                location=Location.from_chain(blockchain),
                address=address,
                limit=limit,
            )

    def _ensure_account(
            self,
            *,
            blockchain: SupportedBlockchain,
            address: str,
            label: str | None,
    ) -> None:
        with self.rotkehlchen.data.db.conn.read_ctx() as cursor:
            existing = self.rotkehlchen.data.db.get_blockchain_accounts(cursor).get(blockchain)
        if address in existing:
            return
        self.rotkehlchen.add_single_blockchain_accounts(
            chain=blockchain,
            account_data=[SingleBlockchainAccountData(address=address, label=label, tags=None)],
        )


class BeanappExchangeEventsService:
    def __init__(self, rotkehlchen: 'Rotkehlchen') -> None:
        self.rotkehlchen = rotkehlchen

    def exchange_events(self, request: BeanappExchangeRequest) -> dict[str, Any]:
        location = _exchange_location(request.exchange_id)
        warnings: list[str] = []
        if request.sync:
            warnings.extend(self._sync_exchange(location=location, request=request))
        with self.rotkehlchen.data.db.conn.read_ctx() as cursor:
            events = _query_exchange_events(
                cursor=cursor,
                location=location,
                exchange_name=request.exchange_name,
                limit=request.limit,
            )
        return _ok_result({
            'events': events,
            'warnings': warnings,
            'exchange_id': location.serialize(),
            'exchange_name': request.exchange_name,
        })

    def start_exchange_sync(self, request: BeanappExchangeRequest) -> dict[str, Any]:
        job = BeanappSyncJob(
            job_id=f'beanapp_exchange_{uuid4().hex}',
            status='queued',
            request=request,
            started_at=_utc_now(),
        )
        _SYNC_JOBS[job.job_id] = job
        gevent.spawn(self._run_exchange_sync_job, job)
        return _ok_result(job.serialize(), status_code=HTTPStatus.ACCEPTED)

    def exchange_sync_status(self, job_id: str) -> dict[str, Any]:
        job = _SYNC_JOBS.get(job_id)
        if job is None:
            return {
                'result': None,
                'message': f'Unknown Beanapp exchange sync job {job_id}',
                'status_code': HTTPStatus.NOT_FOUND,
            }
        return _ok_result(job.serialize())

    def _run_exchange_sync_job(self, job: BeanappSyncJob) -> None:
        job.status = 'running'
        job.progress = 'syncing exchange history'
        try:
            request = job.request
            if not isinstance(request, BeanappExchangeRequest):
                raise TypeError('exchange sync job received wallet request')
            location = _exchange_location(request.exchange_id)
            warnings = self._sync_exchange(location=location, request=request)
            job.progress = 'loading normalized exchange events'
            with self.rotkehlchen.data.db.conn.read_ctx() as cursor:
                events = _query_exchange_events(
                    cursor=cursor,
                    location=location,
                    exchange_name=request.exchange_name,
                    limit=request.limit,
                )
            job.result = {
                'events': events,
                'warnings': warnings,
                'exchange_id': location.serialize(),
                'exchange_name': request.exchange_name,
            }
            job.status = 'succeeded'
            job.progress = 'complete'
        except Exception as exc:
            job.status = 'failed'
            job.error = f'{type(exc).__name__}: {exc!s}'
            job.progress = 'failed'
        finally:
            job.completed_at = _utc_now()

    def _sync_exchange(
        self,
        *,
        location: Location,
        request: BeanappExchangeRequest,
    ) -> list[str]:
        warnings: list[str] = []
        try:
            self.rotkehlchen.exchange_manager.query_exchange_history_events(
                location=location,
                name=request.exchange_name,
            )
        except (InputError, RemoteError, AttributeError) as exc:
            warnings.append(f'exchange history query: {type(exc).__name__}: {exc!s}')
        return warnings


def _query_wallet_events(
    *,
    cursor: 'DBCursor',
    location: Location,
    address: str,
    limit: int,
) -> list[dict[str, Any]]:
    raw_rows = cursor.execute(
        """
        SELECT
            H.identifier,
            H.group_identifier,
            H.sequence_index,
            H.timestamp,
            H.location,
            H.location_label,
            H.asset,
            H.amount,
            H.notes,
            H.type,
            H.subtype,
            H.extra_data,
            C.tx_ref,
            C.counterparty,
            C.address
        FROM history_events H
        LEFT JOIN chain_events_info C ON C.identifier = H.identifier
        WHERE H.location = ?
          AND H.ignored = 0
          AND (
            lower(H.location_label) = lower(?)
            OR lower(C.address) = lower(?)
          )
        ORDER BY H.timestamp DESC, H.group_identifier ASC, H.sequence_index ASC
        LIMIT ?
        """,
        (location.serialize_for_db(), address, address, max(limit * 8, limit)),
    ).fetchall()
    columns = [
        'identifier',
        'group_identifier',
        'sequence_index',
        'timestamp',
        'location',
        'location_label',
        'asset',
        'amount',
        'notes',
        'type',
        'subtype',
        'extra_data',
        'tx_ref',
        'counterparty',
        'address',
    ]
    rows = [dict(zip(columns, row, strict=True)) for row in raw_rows]
    grouped: dict[str, list[Any]] = defaultdict(list)
    for row in rows:
        grouped[row['group_identifier']].append(row)

    events: list[dict[str, Any]] = []
    for group_rows in grouped.values():
        if len(events) >= limit:
            break
        events.append(_normalize_group(group_rows))
    return events


def _query_exchange_events(
    *,
    cursor: 'DBCursor',
    location: Location,
    exchange_name: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    where = ['H.location = ?', 'H.ignored = 0']
    bindings: list[Any] = [location.serialize_for_db()]
    if exchange_name:
        where.append('(H.location_label IS NULL OR lower(H.location_label) = lower(?))')
        bindings.append(exchange_name)
    bindings.append(max(limit * 8, limit))
    raw_rows = cursor.execute(
        f"""
        SELECT
            H.identifier,
            H.group_identifier,
            H.sequence_index,
            H.timestamp,
            H.location,
            H.location_label,
            H.asset,
            H.amount,
            H.notes,
            H.type,
            H.subtype,
            H.extra_data,
            NULL AS tx_ref,
            NULL AS counterparty,
            NULL AS address
        FROM history_events H
        WHERE {' AND '.join(where)}
        ORDER BY H.timestamp DESC, H.group_identifier ASC, H.sequence_index ASC
        LIMIT ?
        """,
        bindings,
    ).fetchall()
    columns = [
        'identifier',
        'group_identifier',
        'sequence_index',
        'timestamp',
        'location',
        'location_label',
        'asset',
        'amount',
        'notes',
        'type',
        'subtype',
        'extra_data',
        'tx_ref',
        'counterparty',
        'address',
    ]
    rows = [dict(zip(columns, row, strict=True)) for row in raw_rows]
    grouped: dict[str, list[Any]] = defaultdict(list)
    for row in rows:
        grouped[row['group_identifier']].append(row)

    events: list[dict[str, Any]] = []
    for group_rows in grouped.values():
        if len(events) >= limit:
            break
        event = _normalize_group(group_rows)
        event['exchange_id'] = location.serialize()
        event['exchange_name'] = exchange_name or event.get('metadata', {}).get('location_label')
        events.append(event)
    return events


def _evm_transaction_count(
        rotkehlchen: 'Rotkehlchen',
        blockchain: SupportedBlockchain,
        address: str,
) -> int:
    if not blockchain.is_evm():
        return 0
    query, bindings = EvmTransactionsFilterQuery.make(
        accounts=[EvmAccount(address=address)],
        chain_id=blockchain.to_chain_id(),
    ).prepare(with_pagination=False)
    query = 'SELECT COUNT(DISTINCT evm_transactions.tx_hash) FROM evm_transactions ' + query
    with rotkehlchen.data.db.conn.read_ctx() as cursor:
        cursor.execute(query, bindings)
        return cursor.fetchone()[0]


def _evm_transaction_hashes(
        rotkehlchen: 'Rotkehlchen',
        blockchain: SupportedBlockchain,
        address: str,
        limit: int,
) -> list[Any]:
    if not blockchain.is_evm():
        return []
    with rotkehlchen.data.db.conn.read_ctx() as cursor:
        transactions = DBEvmTx(rotkehlchen.data.db).get_transactions(
            cursor=cursor,
            filter_=EvmTransactionsFilterQuery.make(
                accounts=[EvmAccount(address=address)],
                chain_id=blockchain.to_chain_id(),
                limit=limit,
                order_by_rules=[('timestamp', False)],
            ),
        )
    return [transaction.tx_hash for transaction in transactions]


def _unique_tx_hashes(tx_hashes: list[Any]) -> list[Any]:
    seen: set[str] = set()
    unique_hashes: list[Any] = []
    for tx_hash in tx_hashes:
        key = str(tx_hash)
        if key in seen:
            continue
        seen.add(key)
        unique_hashes.append(tx_hash)
    return unique_hashes


def _item_after_timestamp(item: dict[str, Any], from_timestamp: Timestamp) -> bool:
    raw_timestamp = item.get('timestamp')
    if not isinstance(raw_timestamp, str):
        return True
    try:
        timestamp = datetime.fromisoformat(raw_timestamp.replace('Z', '+00:00'))
    except ValueError:
        return True
    return int(timestamp.timestamp()) >= from_timestamp


def _exchange_location(exchange_id: str) -> Location:
    normalized = exchange_id.strip().lower().replace('-', '_').replace(' ', '_')
    aliases = {
        'binance_us': 'binanceus',
        'coinbase_pro': 'coinbasepro',
        'crypto_com': 'cryptocom',
    }
    normalized = aliases.get(normalized, normalized)
    for location in Location:
        if location.serialize().lower().replace('-', '_') == normalized:
            return location
    try:
        return Location[normalized.upper()]
    except KeyError as exc:
        raise ValueError(f'Unsupported exchange location {exchange_id}') from exc


def _ok_result(result: Any, status_code: HTTPStatus = HTTPStatus.OK) -> dict[str, Any]:
    return {
        'result': result,
        'message': '',
        'status_code': status_code,
    }


def _utc_now() -> str:
    return datetime.now(tz=timezone.utc).replace(microsecond=0).isoformat().replace('+00:00', 'Z')


def default_from_timestamp() -> Timestamp:
    try:
        lookback_days = int(
            os.environ.get('BEANAPP_ROTKI_LOOKBACK_DAYS') or
            os.environ.get('ROTKI_SYNC_LOOKBACK_DAYS') or
            '0',
        )
    except ValueError:
        lookback_days = 0
    if lookback_days <= 0:
        return Timestamp(0)
    return Timestamp(max(0, ts_now() - lookback_days * 86400))


def _normalize_group(rows: list[Any]) -> dict[str, Any]:
    first = rows[0]
    tx_hash = _tx_hash(first['tx_ref'])
    legs = [
        leg
        for index, row in enumerate(rows)
        if (leg := _normalize_leg(row, index)) is not None
    ]
    event_type = _event_type(rows, legs)
    return {
        'event_identifier': str(first['group_identifier']),
        'tx_hash': tx_hash,
        'chain': Location.deserialize_from_db(first['location']).serialize(),
        'event_type': event_type,
        'occurred_at': _datetime_from_rotki_timestamp(first['timestamp']),
        'narration': first['notes'] or f'{event_type.replace("_", " ").title()} {tx_hash[:10]}',
        'legs': legs,
        'metadata': {
            'rotki_location': Location.deserialize_from_db(first['location']).serialize(),
            'location_label': first['location_label'],
            'counterparty': first['counterparty'],
        },
        'raw': {
            'rows': [_json_safe(row) for row in rows],
        },
    }


def _datetime_from_rotki_timestamp(value: Any) -> str:
    timestamp = int(value)
    if timestamp > 10_000_000_000:
        timestamp //= 1000
    return datetime.fromtimestamp(
        timestamp,
        tz=timezone.utc,
    ).replace(microsecond=0).isoformat().replace('+00:00', 'Z')


def _normalize_leg(row: Any, index: int) -> dict[str, Any] | None:
    role = _role(row['type'], row['subtype'])
    if role is None:
        return None
    amount = str(row['amount'])
    if amount in {'', '0'}:
        return None
    asset_id = str(row['asset'])
    return {
        'role': role,
        'asset_symbol': _asset_symbol(asset_id),
        'asset_id': asset_id,
        'amount': amount.lstrip('-'),
        'chain': Location.deserialize_from_db(row['location']).serialize(),
        'sort_order': index,
    }


def _json_safe(value: Any) -> Any:
    if isinstance(value, bytes):
        return '0x' + hexlify(value).decode('ascii')
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_json_safe(item) for item in value]
    return value


def _role(event_type: str, event_subtype: str) -> str | None:
    normalized_type = event_type.lower()
    normalized_subtype = event_subtype.lower()
    if normalized_subtype == 'fee':
        return 'fee'
    if normalized_subtype in {'spend', 'deposit_asset', 'payback_debt', 'return_wrapped'}:
        return 'sent'
    if normalized_type in {'spend', 'withdrawal', 'burn'}:
        return 'sent'
    if normalized_subtype in {
        'receive',
        'reward',
        'airdrop',
        'interest',
        'interest_payment',
        'receive_wrapped',
        'remove_asset',
        'refund',
        'cashback',
    }:
        return 'received'
    if normalized_type in {'receive', 'deposit', 'staking', 'mint'}:
        return 'received'
    return None


def _event_type(rows: list[Any], legs: list[dict[str, Any]]) -> str:
    row_types = {str(row['type']).lower() for row in rows}
    row_subtypes = {str(row['subtype']).lower() for row in rows}
    roles = {leg['role'] for leg in legs if leg['role'] != 'fee'}
    if 'approve' in row_subtypes:
        return 'approval'
    if 'airdrop' in row_subtypes:
        return 'airdrop'
    if 'bridge' in row_subtypes:
        return 'bridge'
    if {'reward', 'interest', 'interest_payment'} & row_subtypes:
        return 'reward'
    if 'generate_debt' in row_subtypes:
        return 'borrow'
    if 'payback_debt' in row_subtypes:
        return 'repay'
    if 'trade' in row_types or 'multi_trade' in row_types or roles == {'sent', 'received'}:
        return 'swap'
    if roles == {'sent'}:
        return 'send'
    if roles == {'received'}:
        return 'receive'
    return 'unknown_contract'


def _asset_symbol(asset_id: str) -> str:
    try:
        return Asset(asset_id).symbol_or_name()
    except (UnknownAsset, WrongAssetType):
        return asset_id


def _tx_hash(tx_ref: bytes | None) -> str:
    if tx_ref is None:
        return ''
    return '0x' + hexlify(tx_ref).decode('ascii')


def _blockchain(chain: str) -> SupportedBlockchain:
    normalized = chain.strip().lower()
    try:
        return CHAIN_TO_BLOCKCHAIN[normalized]
    except KeyError as exc:
        supported = ', '.join(sorted(CHAIN_TO_BLOCKCHAIN))
        raise InputError(f'Unsupported Beanapp sidecar chain {chain}. Supported: {supported}') from exc
