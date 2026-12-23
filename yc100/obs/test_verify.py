"""Require a real downstream per-item span chain for a Tempo probe."""
import base64
import unittest

import verify


class Probe(unittest.TestCase):
    def setUp(self):
        self.tid = '01' * 16
        self.doc = {'batches': []}

        def batch(service, host, *spans):
            attrs = [{'key': k, 'value': {'stringValue': v}} for k, v in
                     [('service.name', service), ('service.instance.id', host)]]
            self.doc['batches'].append({'resource': {'attributes': attrs}, 'scopeSpans': [{'spans': spans}]})

        def span(name, kind, sid, parent):
            def enc(h):
                return base64.b64encode(bytes.fromhex(h)).decode()
            return dict(name=name, kind='SPAN_KIND_'+kind, traceId=enc(self.tid),
                        spanId=enc(sid*8), parentSpanId=enc(parent*8))

        self.server = span('gateway.v1.CacheGateway/Get', 'SERVER', '02', '01')
        self.client = span('bidi.request', 'CLIENT', '03', '02')
        self.storage = span('bidi.handle', 'SERVER', '04', '03')
        batch('storage-node', 'b-1-2', self.storage)
        batch('api-gateway', 'gw-b', self.client, self.server)

    def test_one_request_not_the_stream(self):
        verify.check_trace(self.doc, 'gw-b', self.tid)
        for host, tid in [('gw-a', self.tid), ('gw-b', '02'*16)]:
            with self.assertRaises(ValueError):
                verify.check_trace(self.doc, host, tid)
        for span in (self.client, self.storage):
            for field in ('parentSpanId', 'name', 'kind', 'traceId'):
                before = span.pop(field)
                with self.assertRaises(ValueError, msg=field):
                    verify.check_trace(self.doc, 'gw-b', self.tid)
                span[field] = before

    def test_unary_is_not_a_bidi_probe(self):
        self.client['name'] = self.storage['name'] = self.server['name']
        self.client['events'] = [{'name': e} for e in ('grpc.out_payload', 'grpc.in_payload', 'grpc.end')]
        with self.assertRaises(ValueError):
            verify.check_trace(self.doc, 'gw-b', self.tid)


if __name__ == '__main__':
    unittest.main()
