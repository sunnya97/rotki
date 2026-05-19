from __future__ import annotations

import os
from http import HTTPStatus
from typing import Any

from flask import Response, request

from rotkehlchen.api.rest import make_response_from_dict
from rotkehlchen.api.v1.common_resources import BaseMethodView
from rotkehlchen.api.services.beanapp import BeanappWalletEventsService, BeanappWalletRequest


class BeanappWalletEventsResource(BaseMethodView):
    def post(self) -> Response:
        token = os.environ.get('BEANAPP_ROTKI_TOKEN')
        if token:
            provided = request.headers.get('Authorization', '')
            if provided != f'Bearer {token}':
                return make_response_from_dict({
                    'result': None,
                    'message': 'Invalid Beanapp sidecar token',
                    'status_code': HTTPStatus.UNAUTHORIZED,
                })

        if self.rest_api.rotkehlchen.user_is_logged_in is False:
            return make_response_from_dict({
                'result': None,
                'message': 'No rotki user is currently logged in',
                'status_code': HTTPStatus.CONFLICT,
            })

        body: dict[str, Any] = request.get_json(silent=True) or {}
        try:
            wallet_request = BeanappWalletRequest(
                chain=str(body['chain']),
                address=str(body['address']),
                label=body.get('label'),
                limit=max(1, min(int(body.get('limit', 50)), 500)),
                sync=bool(body.get('sync', True)),
            )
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
