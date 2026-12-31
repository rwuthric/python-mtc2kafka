import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from mtc2kafka.connectors import CSVSinkConnector


class TestCSVSinkConnector(unittest.TestCase):

    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

        class Sink(CSVSinkConnector):
            bootstrap_servers = ['localhost']
            deviceUUID = 'machine'
            ids = ['speed']
            meta_data = ['start']
            start_id = 'start'
            stop_id = 'stop'
            storageFolder = folder.name
            history_file = str(self.root / 'history')

        self.sink = Sink()

    def record(self, store, events):
        messages = [
            SimpleNamespace(key='machine', headers=[], value={
                'id': key, 'value': value, 'attributes': {'timestamp': str(i)}
            })
            for i, (key, value) in enumerate(events)
        ]
        with patch('mtc2kafka.connectors.csvsinkconnector.KafkaConsumer', return_value=messages):
            store()
        self.assertIsNone(self.sink.files)

    def test_repeated_start_keeps_single_file(self):
        self.record(self.sink.store_to_single_file, [
            ('start', 'job'), ('speed', '10'), ('speed', '20'),
            ('start', 'job'), ('speed', '30'), ('stop', 'end'),
            ('start', 'next'), ('speed', '40'), ('stop', 'end')
        ])
        rows = (self.root / 'job' / 'data.csv').read_text().splitlines()
        self.assertEqual(rows, ['timestamp,speed', '0,UNAVAILABLE', '1,10', '2,20', '4,30'])
        self.assertIn('7,40', (self.root / 'next' / 'data.csv').read_text())

    def test_new_job_closes_the_previous_file(self):
        self.record(self.sink.store_to_single_file, [
            ('start', 'one'), ('speed', '10'), ('start', 'two'),
            ('speed', '20'), ('stop', 'end')
        ])
        self.assertIn('1,10', (self.root / 'one' / 'data.csv').read_text())
        self.assertIn('3,20', (self.root / 'two' / 'data.csv').read_text())

    def test_repeated_start_keeps_multiple_files(self):
        self.record(self.sink.store_to_multiple_files, [
            ('start', 'job'), ('speed', '10'), ('start', 'job'),
            ('speed', '20'), ('stop', 'end')
        ])
        rows = (self.root / 'job' / 'speed.csv').read_text().splitlines()
        self.assertEqual(rows, ['timestamp,speed', '0,UNAVAILABLE', '1,10', '3,20'])
