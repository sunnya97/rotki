from __future__ import annotations

from binascii import hexlify
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from http import HTTPStatus
from typing import TYPE_CHECKING, Any

from eth_utils import to_checksum_address

from rotkehlchen.assets.asset import Asset
from rotkehlchen.chain.accounts import SingleBlockchainAccountData
from rotkehlchen.errors.asset import UnknownAsset, WrongAssetType
from rotkehlchen.errors.misc import InputError, RemoteError, TagConstraintError
from rotkehlchen.types import Location, SupportedBlockchain, Timestamp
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


@dataclass(frozen=True)
class BeanappWalletRequest:
    chain: str
    address: str
    label: str | None
    limit: int
    sync: bool


class BeanappWalletEventsService:
    def __init__(self, rotkehlchen: 'Rotkehlchen') -> None:
        self.rotkehlchen = rotkehlchen

    def wallet_events(self, request: BeanappWalletRequest) -> dict[str, Any]:
        blockchain = _blockchain(request.chain)
        address = to_checksum_address(request.address)
        warnings: list[str] = []

        if request.sync:
            try:
                self._ensure_account(blockchain=blockchain, address=address, label=request.label)
                self.rotkehlchen.chains_aggregator.get_chain_manager(
                    blockchain=blockchain,
                ).query_transactions(
                    addresses=[address],
                    from_timestamp=Timestamp(0),
                    to_timestamp=Timestamp(ts_now()),
                )
            except (InputError, RemoteError, TagConstraintError, AttributeError) as exc:
                warnings.append(f'{type(exc).__name__}: {exc!s}')

        with self.rotkehlchen.data.db.conn.read_ctx() as cursor:
            events = _query_wallet_events(
                cursor=cursor,
                location=Location.from_chain(blockchain),
                address=address,
                limit=request.limit,
            )

        return {
            'result': {
                'events': events,
                'warnings': warnings,
                'chain': request.chain,
                'address': address,
            },
            'message': '',
            'status_code': HTTPStatus.OK,
        }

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


def _query_wallet_events(
    *,
    cursor: 'DBCursor',
    location: Location,
    address: str,
    limit: int,
) -> list[dict[str, Any]]:
    rows = cursor.execute(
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
    grouped: dict[str, list[Any]] = defaultdict(list)
    for row in rows:
        grouped[row['group_identifier']].append(row)

    events: list[dict[str, Any]] = []
    for group_rows in grouped.values():
        if len(events) >= limit:
            break
        events.append(_normalize_group(group_rows))
    return events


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
        'occurred_at': datetime.fromtimestamp(
            first['timestamp'],
            tz=timezone.utc,
        ).replace(microsecond=0).isoformat().replace('+00:00', 'Z'),
        'narration': first['notes'] or f'{event_type.replace("_", " ").title()} {tx_hash[:10]}',
        'legs': legs,
        'metadata': {
            'rotki_location': Location.deserialize_from_db(first['location']).serialize(),
            'counterparty': first['counterparty'],
        },
        'raw': {
            'rows': [dict(row) for row in rows],
        },
    }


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
