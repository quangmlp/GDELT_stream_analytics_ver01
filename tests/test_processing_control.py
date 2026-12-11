import copy
import hashlib
import unittest

from processing.streaming.control import completed_source


class CompletionTests(unittest.TestCase):
    def fixture(self,accepted=2,rejected=0,empty=False):
        destination={'epoch':'producer','cluster_id':'cluster','topics':{'topic':{'partitions':[0,1,2]}}}
        digest=hashlib.sha256(b'rows' if accepted else b'').hexdigest()
        publication={'state':'COMPLETE','source_version':'source','destination':destination,'cursor':accepted,
                     'valid_empty':empty,'bound':{'counts':{'accepted':accepted,'rejected':rejected,'total':accepted+rejected},
                                                'output_sha256':digest,
                                                'rejected':[[n,'INVALID_UTF8'] for n in range(accepted+1,accepted+rejected+1)]},
                     'barriers':{'topic:0':4} if accepted else {},'first_offsets':{'topic:0':2} if accepted else {}}
        return publication,{'valid_empty':empty},(accepted,digest),{
            'destination':destination,'initial_offsets':{'topic':{'0':0,'1':0,'2':0}}},{'topic':{'0':4,'1':0,'2':0}}

    def test_partial_duplicate_missing_input_wrong_epoch_and_digest(self):
        args=self.fixture();self.assertTrue(completed_source(*args))
        for index,path,value in [(4,('topic','0'),3),(3,('initial_offsets','topic','0'),3),
                                 (0,('destination','epoch'),'wrong'),(0,('unresolved',),True),
                                 (0,('state',),'PUBLISHING'),(0,('cursor',),1)]:
            changed=[copy.deepcopy(a) for a in args];target=changed[index]
            for k in path[:-1]:target=target[k]
            target[path[-1]]=value
            self.assertFalse(completed_source(*changed))
        self.assertFalse(completed_source(args[0],args[1],(1,args[2][1]),args[3],args[4]))
        legacy=copy.deepcopy(args[0]);del legacy['bound']['rejected']  # ADR-004 D1: no reject identities
        self.assertFalse(completed_source(legacy,*args[1:]))

    def test_verified_empty_and_all_rejected_account_without_offset(self):
        self.assertTrue(completed_source(*self.fixture(0,0,True)))
        self.assertTrue(completed_source(*self.fixture(0,2,False)))
        args=list(self.fixture(0,2,False));args[1]['valid_empty']=True
        self.assertFalse(completed_source(*args))
