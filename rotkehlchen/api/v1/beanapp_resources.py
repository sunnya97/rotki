from __future__ import annotations

import os
from http import HTTPStatus
from typing import Any

from flask import Response, request

from rotkehlchen.api.rest import make_response_from_dict
from rotkehlchen.api.v1.common_resources import BaseMethodView
from rotkehlchen.api.services.beanapp import (
    BeanappExchangeEventsService,
    BeanappExchangeRequest,
    BeanappWalletEventsService,
    BeanappWalletRequest,
    default_from_timestamp,
)
from rotkehlchen.types import Timestamp


class BeanappAuthMixin:
    def _auth_error(self) -> dict[str, Any] | None:
        token = os.environ.get('BEANAPP_ROTKI_TOKEN')
        if token:
            provided = request.headers.get('Authorization', '')
            if provided != f'Bearer {token}':
                return {
                    'result': None,
                    'message': 'Invalid Beanapp sidecar token',
                    'status_code': HTTPStatus.UNAUTHORIZED,
                }

        if self.rest_api.rotkehlchen.user_is_logged_in is False:
            return {
                'result': None,
                'message': 'No rotki user is currently logged in',
                'status_code': HTTPStatus.CONFLICT,
            }
        return None

    @staticmethod
    def _wallet_request_from_body() -> BeanappWalletRequest:
        body: dict[str, Any] = request.get_json(silent=True) or {}
        from_timestamp = body.get('from_timestamp')
        return BeanappWalletRequest(
            chain=str(body['chain']),
            address=str(body['address']),
            label=body.get('label'),
            limit=max(1, min(int(body.get('limit', 50)), 500)),
            sync=bool(body.get('sync', True)),
            from_timestamp=Timestamp(
                int(from_timestamp) if from_timestamp is not None else default_from_timestamp(),
            ),
        )

    @staticmethod
    def _exchange_request_from_body() -> BeanappExchangeRequest:
        body: dict[str, Any] = request.get_json(silent=True) or {}
        from_timestamp = body.get('from_timestamp')
        return BeanappExchangeRequest(
            exchange_id=str(body['exchange_id']),
            exchange_name=body.get('exchange_name'),
            label=body.get('label'),
            limit=max(1, min(int(body.get('limit', 50)), 500)),
            sync=bool(body.get('sync', True)),
            from_timestamp=Timestamp(
                int(from_timestamp) if from_timestamp is not None else default_from_timestamp(),
            ),
        )


class BeanappWalletEventsResource(BeanappAuthMixin, BaseMethodView):
    def post(self) -> Response:
        if (auth_error := self._auth_error()) is not None:
            return make_response_from_dict(auth_error)

        try:
            wallet_request = self._wallet_request_from_body()
        except (KeyError, TypeError, ValueError) as exc:
            return make_response_from_dict({
                'result': None,
                'message': f'Invalid Beanapp wallet request: {exc!s}',
                'status_code': HTTPStatus.BAD_REQUEST,
            })

        try:
            return make_response_from_dict(
                BeanappWalletEventsService(self.rest_api.rotkehlchen).wallet_events(wallet_request),
            )
        except Exception as exc:
            return make_response_from_dict({
                'result': None,
                'message': f'{type(exc).__name__}: {exc!s}',
                'status_code': HTTPStatus.BAD_GATEWAY,
            })


class BeanappWalletSyncResource(BeanappAuthMixin, BaseMethodView):
    def post(self) -> Response:
        if (auth_error := self._auth_error()) is not None:
            return make_response_from_dict(auth_error)

        try:
            wallet_request = self._wallet_request_from_body()
        except (KeyError, TypeError, ValueError) as exc:
            return make_response_from_dict({
                'result': None,
                'message': f'Invalid Beanapp wallet request: {exc!s}',
                'status_code': HTTPStatus.BAD_REQUEST,
            })

        try:
            return make_response_from_dict(
                BeanappWalletEventsService(self.rest_api.rotkehlchen).start_wallet_sync(wallet_request),
            )
        except Exception as exc:
            return make_response_from_dict({
                'result': None,
                'message': f'{type(exc).__name__}: {exc!s}',
                'status_code': HTTPStatus.BAD_GATEWAY,
            })


class BeanappWalletSyncStatusResource(BeanappAuthMixin, BaseMethodView):
    def get(self, job_id: str) -> Response:
        if (auth_error := self._auth_error()) is not None:
            return make_response_from_dict(auth_error)
        return make_response_from_dict(
            BeanappWalletEventsService(self.rest_api.rotkehlchen).wallet_sync_status(job_id),
        )


class BeanappExchangeEventsResource(BeanappAuthMixin, BaseMethodView):
    def post(self) -> Response:
        if (auth_error := self._auth_error()) is not None:
            return make_response_from_dict(auth_error)

        try:
            exchange_request = self._exchange_request_from_body()
        except (KeyError, TypeError, ValueError) as exc:
            return make_response_from_dict({
                'result': None,
                'message': f'Invalid Beanapp exchange request: {exc!s}',
                'status_code': HTTPStatus.BAD_REQUEST,
            })

        try:
            return make_response_from_dict(
                BeanappExchangeEventsService(self.rest_api.rotkehlchen).exchange_events(exchange_request),
            )
        except Exception as exc:
            return make_response_from_dict({
                'result': None,
                'message': f'{type(exc).__name__}: {exc!s}',
                'status_code': HTTPStatus.BAD_GATEWAY,
            })


class BeanappExchangeSyncResource(BeanappAuthMixin, BaseMethodView):
    def post(self) -> Response:
        if (auth_error := self._auth_error()) is not None:
            return make_response_from_dict(auth_error)

        try:
            exchange_request = self._exchange_request_from_body()
        except (KeyError, TypeError, ValueError) as exc:
            return make_response_from_dict({
                'result': None,
                'message': f'Invalid Beanapp exchange request: {exc!s}',
                'status_code': HTTPStatus.BAD_REQUEST,
            })

        try:
            return make_response_from_dict(
                BeanappExchangeEventsService(self.rest_api.rotkehlchen).start_exchange_sync(exchange_request),
            )
        except Exception as exc:
            return make_response_from_dict({
                'result': None,
                'message': f'{type(exc).__name__}: {exc!s}',
                'status_code': HTTPStatus.BAD_GATEWAY,
            })


class BeanappExchangeSyncStatusResource(BeanappAuthMixin, BaseMethodView):
    def get(self, job_id: str) -> Response:
        if (auth_error := self._auth_error()) is not None:
            return make_response_from_dict(auth_error)
        return make_response_from_dict(
            BeanappExchangeEventsService(self.rest_api.rotkehlchen).exchange_sync_status(job_id),
        )
