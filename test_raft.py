import asyncio
import tempfile
import unittest
from pathlib import Path

from benchmark import free_ports, ready, run
from raft import Node
from studio import Lab


class Protocol(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(tmp)/"replica.db"
        self.node = self.open()

    def open(self):
        node = Node(0,self.path,[],None)
        self.addCleanup(node.store.db.close)
        return node

    def test_one_vote_survives_restart(self):
        ballot = dict(type="vote",term=4,sender=1,last=0,last_term=0)
        self.assertTrue(self.node.receive(ballot)["ok"])
        fresh = self.open()
        self.assertFalse(fresh.receive(dict(ballot,sender=2))["ok"])
        self.assertFalse(fresh.receive(dict(ballot,term=3))["ok"])

    def test_conflict_repair_and_commit_guard(self):
        first = [1,"put","a","kept"]
        packet = dict(type="append",term=1,sender=1,prev=0,prev_term=0,
                      entries=[first,[1,"put","b","lost"]],commit=1)
        self.assertTrue(self.node.receive(packet)["ok"])
        self.assertEqual(self.node.state,{"a":"kept"})
        self.assertFalse(self.node.receive(dict(packet,term=2,prev=1,prev_term=8))["ok"])
        self.assertTrue(self.node.receive(dict(packet,term=2,prev=1,prev_term=1,
            entries=[[2,"put","b","new"]],commit=2))["ok"])
        self.assertFalse(self.node.receive(dict(packet,term=3,entries=[[3,"del","a",""]]))["ok"])
        self.assertEqual(self.open().state,{"a":"kept","b":"new"})

    def test_reject_stale_candidate(self):
        self.node.receive(dict(type="append",term=2,sender=2,prev=0,prev_term=0,
                               entries=[[2,"noop","",""]],commit=1))
        self.assertFalse(self.node.receive(dict(type="vote",term=3,sender=1,last=9,last_term=1))["ok"])


class Integration(unittest.IsolatedAsyncioTestCase):
    async def test_crash_minority_restart(self):
        result = await run(10)
        self.assertEqual(result["verified_after_restart"],11)

    async def test_multibatch_catchup_and_delete(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        async with Lab(tmp,free_ports()) as lab:
            leader = await ready(lab)
            peer = (leader["id"]+1)%3
            await lab.stop(peer)
            for i in range(70):
                reply = await lab.command(dict(op="put",key="x",value=str(i)))
                self.assertEqual(reply["value"],str(i))
            await lab.start(peer)
            await ready(lab)
            await lab.stop(leader["id"])
            await ready(lab,2)
            self.assertEqual((await lab.command(dict(op="get",key="x")))["value"],"69")
            self.assertIsNone((await lab.command(dict(op="del",key="x")))["value"])
            self.assertIsNone((await lab.command(dict(op="get",key="x")))["value"])


class Partition(unittest.IsolatedAsyncioTestCase):
    async def test_split_and_heal(self):
        tmp=self.enterContext(tempfile.TemporaryDirectory())
        async with Lab(tmp,free_ports()) as lab:
            old=(await ready(lab))['id']
            lab.partition(old,True)
            reply=await lab.contact(old,dict(op='put',key='lost',value='bad'))
            self.assertIn('error',reply)
            for _ in range(60):
                await asyncio.sleep(.1)
                write=await lab.command(dict(op='put',key='good',value='yes'))
                if write.get('value')=='yes':
                    break
            self.assertEqual(write.get('value'),'yes')
            lab.partition(old,False)
            state=await ready(lab)
            self.assertEqual(dict(state['items']),{'good':'yes'})
