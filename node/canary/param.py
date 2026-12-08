import os
from io import BytesIO

from aleo_types import Block, Field, u16, u32
from ..param import NetworkBase, load_program


class Canary(NetworkBase):
    edition = u16()
    network_id = u16(2)
    version = u32(28)

    genesis_block = Block.load(BytesIO(open(os.path.join(os.path.dirname(__file__), "block.genesis"), "rb").read()))
    dev_genesis_block = Block.load(BytesIO(open(os.path.join(os.path.dirname(__file__), "dev.genesis"), "rb").read()))
    
    block_locator_num_recents = 100
    block_locator_recent_interval = 1
    block_locator_checkpoint_interval = 10000

    deployment_fee_multiplier = 1000
    synthesis_fee_multiplier = 25

    ans_registry = "aleo_name_service_registry_v3.aleo"

    restrictions_id = Field(7562506206353711030068167991213732850758501012603348777370400520506564970105)

    consensus_v2_height = 2_900_000
    consensus_v3_height = 4_560_000
    consensus_v4_height = 5_730_000
    consensus_v8_height = 7_565_000
    consensus_v9_height = 8_028_000
    consensus_v12_height = 10_030_000
    consensus_v13_height = 10_881_000

    builtin_programs = [
        (load_program("credits.aleo"), 0, 0),
        (load_program("credits_v1.aleo"), 1, consensus_v8_height),
    ]
