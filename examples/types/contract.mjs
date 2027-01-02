import assert from 'node:assert/strict';
import { compileAsyncApi } from 'asyncapi-typescript';
import { parseContract, toIceberg } from 'data-contracts-typescript';
import { contractColumns, defineRecord } from 'lakeflow/types';

const contract = parseContract(`
apiVersion: v3.2.0
kind: DataContract
id: order-payments
name: Order payments
version: 1.0.0
status: active
schema:
  - name: payments
    properties:
      - { name: id, logicalType: integer, physicalType: BIGINT, required: true }
      - { name: amount, logicalType: number, physicalType: "DECIMAL(26,4)", required: true }
      - { name: observed, logicalType: timestamp, physicalType: TIMESTAMPTZ, required: true }
      - { name: memo, logicalType: string }
`);
const payment = defineRecord(contractColumns(toIceberg(contract)));
const api = compileAsyncApi({
  asyncapi: '3.0.0',
  info: { title: 'Payments', version: contract.version },
  channels: {
    orders: { address: 'orders', messages: { payment: { payload: payment.jsonSchema() } } },
  },
  operations: {
    publish: { action: 'send', channel: { $ref: '#/channels/orders' } },
    read: { action: 'receive', channel: { $ref: '#/channels/orders' } },
  },
});
const row = { id: 9007199254740993n, amount: -12345678901234567890123456n, observed: -1n, memo: null };
const payload = payment.encode(row);
const sent = api.send('publish', { payload });
const received = api.receive('read', { address: sent.address, payload: sent.payload });
assert.deepEqual(payment.decode(received.payload), row);
assert.throws(() => api.send('publish', { payload: { ...payload, amount: '1.23456' } }));
assert.throws(() => api.send('publish', { payload: { ...payload, id: '9223372036854775808' } }));
console.log(payment.stringify(row));
