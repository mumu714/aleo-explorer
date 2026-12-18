from hashlib import sha3_256
from io import BytesIO

from aleo_explorer_rust import RustExecuteError

from aleo_types import *
from db import Database
from node import Network
from util.global_cache import get_program
from .environment import Registers

_g_powers_cache: list[Group] | None = None

def _get_g_powers() -> list[Group]:
    global _g_powers_cache
    if _g_powers_cache is None:
        _g_powers_cache = [Group.load(BytesIO(b)) for b in aleo_explorer_rust.aleo_g_powers()]
    return _g_powers_cache


class FinalizeState:
    def __init__(self, block: Block):
        self.block_height = block.height
        if block.height > Network.consensus_v12_height:
            self.block_timestamp = block.header.metadata.timestamp
        else:
            self.block_timestamp = None
        self.random_seed = aleo_explorer_rust.finalize_random_seed(
            block.round,
            block.height,
            block.cumulative_weight,
            block.cumulative_proof_target,
            block.previous_hash.dump(),
            self.block_timestamp
        )
        if len(self.random_seed) != 32:
            raise RuntimeError("invalid random seed length")

async def load_plaintext_from_operand(operand: Operand, registers: Registers, finalize_state: FinalizeState, db: Database, program: Program) -> Plaintext:
    if isinstance(operand, LiteralOperand):
        return LiteralPlaintext(literal=operand.literal)
    elif isinstance(operand, RegisterOperand):
        register = operand.register
        if isinstance(register, LocatorRegister):
            value = registers[int(register.locator)]
            if not isinstance(value, PlaintextValue):
                raise RustExecuteError("register is not plaintext")
            return value.plaintext
        elif isinstance(register, AccessRegister):
            value = registers[int(register.locator)]
            if isinstance(value, PlaintextValue):
                plaintext = value.plaintext
                for access in register.accesses:
                    if isinstance(access, MemberAccess):
                        if not isinstance(plaintext, StructPlaintext):
                            raise TypeError("register is not struct")
                        plaintext = plaintext.get_member(access.identifier)
                    elif isinstance(access, IndexAccess):
                        if not isinstance(plaintext, ArrayPlaintext):
                            raise TypeError("register is not array")
                        plaintext = plaintext[access.index]
                return plaintext
            elif isinstance(value, FutureValue):
                next_value: Plaintext | Future = value.future
                for access in register.accesses:
                    if isinstance(access, MemberAccess):
                        if not isinstance(next_value, StructPlaintext):
                            raise TypeError("register is not struct")
                        next_value = next_value.get_member(access.identifier)
                    elif isinstance(access, IndexAccess):
                        if isinstance(next_value, Future):
                            argument = next_value.arguments[access.index]
                            if isinstance(argument, FutureArgument):
                                next_value = argument.future
                            elif isinstance(argument, PlaintextArgument):
                                next_value = argument.plaintext
                        if isinstance(next_value, ArrayPlaintext):
                            next_value = next_value[access.index]
                if not isinstance(next_value, Plaintext):
                    raise RustExecuteError("register is not plaintext")
                return next_value
            else:
                raise NotImplementedError
        else:
            raise NotImplementedError
    elif isinstance(operand, BlockHeightOperand):
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.U32,
                primitive=finalize_state.block_height
            )
        )
    elif isinstance(operand, ProgramIDOperand):
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Address,
                primitive=Address.loads(aleo_explorer_rust.program_id_to_address(str(operand.program_id)))
            )
        )
    elif isinstance(operand, NetworkIDOperand):
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.U16,
                primitive=Network.network_id
            )
        )
    elif isinstance(operand, ChecksumOperand):
        if operand.program_id.value is not None:
            program_id = str(operand.program_id.value)
            latest_edition = await db.get_program_latest_edition(program_id)
            if latest_edition is None:
                raise RuntimeError("program not found")
            program_bytes = await db.get_program(program_id, latest_edition)
            if program_bytes is None:
                raise RuntimeError("program not found")
        else:
            program_bytes = program.dump()
        program_string = aleo_explorer_rust.program_to_string(program_bytes)
        checksum = sha3_256(program_string.encode("utf-8")).digest()
        return ArrayPlaintext(
            elements=Vec[Plaintext, u32]([
                LiteralPlaintext(
                    literal=Literal(
                        type_=Literal.Type.U8,
                        primitive=u8(checksum[i])
                    )
                ) for i in range(32)
            ])
        )
    elif isinstance(operand, ComponentChecksumOperand):
        if operand.program_id.value is not None:
            program_id = str(operand.program_id.value)
            latest_edition = await db.get_program_latest_edition(program_id)
            if latest_edition is None:
                raise RuntimeError("program not found")
            program_bytes = await db.get_program(program_id, latest_edition)
            if program_bytes is None:
                raise RuntimeError("program not found")
        else:
            program_bytes = program.dump()
        component_string = aleo_explorer_rust.component_to_string(program_bytes, str(operand.name))
        checksum = sha3_256(component_string.encode("utf-8")).digest()
        return ArrayPlaintext(
            elements=Vec[Plaintext, u32]([
                LiteralPlaintext(
                    literal=Literal(
                        type_=Literal.Type.U8,
                        primitive=u8(checksum[i])
                    )
                ) for i in range(32)
            ])
        )
    elif isinstance(operand, EditionOperand):
        program_id = str(operand.program_id.value or program.id)
        # 内置程序不在数据库里，按区块高度取当时生效的版本
        if Network.is_builtin_program(program_id):
            builtin = Network.get_builtin_program_at(program_id, int(finalize_state.block_height))
            current_edition = builtin[1] if builtin else None
        else:
            current_edition = await db.get_program_latest_edition(program_id)
        # 只有在构造函数里读自身的 edition 才是"正在部署的新版本"；普通 finalize 里就是当前版本
        if operand.program_id.value is None and registers.is_constructor:
            current_edition = 0 if current_edition is None else current_edition + 1
        if current_edition is None:
            raise RustExecuteError(f"program {program_id} not found")
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.U16,
                primitive=u16(current_edition)
            )
        )
    elif isinstance(operand, ProgramOwnerOperand):
        if operand.program_id.value is not None:
            program_id = str(operand.program_id.value)
            latest_edition = await db.get_program_latest_edition(program_id)
            if latest_edition is None:
                raise RuntimeError("program not found")
            program_owner = await db.get_program_owner(program_id, latest_edition)
            if program_owner is None:
                raise AssertionError("program owner is not available")
        else:
            program_owner = registers.owner
            if program_owner is None:
                # from normal finalize
                latest_edition = await db.get_program_latest_edition(str(program.id))
                if latest_edition is None:
                    raise RuntimeError("program not found")
                program_owner = await db.get_program_owner(str(program.id), latest_edition)
                if program_owner is None:
                    raise AssertionError("program owner is not available")
            else:
                program_owner = str(program_owner)
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Address,
                primitive=Address.loads(program_owner)
            )
        )
    elif isinstance(operand, BlockTimestampOperand):
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.I64,
                primitive=cast(i64, finalize_state.block_timestamp)
            )
        )
    elif isinstance(operand, AleoGeneratorOperand):
        g_powers = _get_g_powers()
        return LiteralPlaintext(
            literal=Literal(
                type_=Literal.Type.Group,
                primitive=g_powers[0]
            )
        )
    elif isinstance(operand, AleoGeneratorPowersOperand):
        g_powers = _get_g_powers()
        if operand.index.value is not None:
            return LiteralPlaintext(
                literal=Literal(
                    type_=Literal.Type.Group,
                    primitive=g_powers[int(operand.index.value)]
                )
            )
        else:
            return ArrayPlaintext(
                elements=Vec[Plaintext, u32]([
                    LiteralPlaintext(
                        literal=Literal(
                            type_=Literal.Type.Group,
                            primitive=g
                        )
                    ) for g in g_powers
                ])
            )
    else:
        raise NotImplementedError

async def load_active_program(db: Database, program_id: str, finalize_state: FinalizeState) -> Program:
    """取当前区块高度下生效的程序：内置程序按高度取，其他程序取数据库里的最新版本。"""
    if Network.is_builtin_program(program_id):
        builtin = Network.get_builtin_program_at(program_id, int(finalize_state.block_height))
        program = builtin[0] if builtin else None
    else:
        edition = await db.get_program_latest_edition(program_id)
        program = await get_program(db, program_id, edition) if edition is not None else None
    if program is None:
        raise RustExecuteError(f"External stack for '{program_id}' does not exist")
    return program


_literal_names = frozenset(str(t) for t in LiteralType)


def _dynamic_identifier(name: str) -> Identifier:
    """按 snarkVM Identifier 的规则校验动态传入的名字，不合法时交易应被拒绝。"""
    if not name or not name[0].isascii() or not name[0].isalpha():
        raise RustExecuteError("Identifier must start with an ASCII letter")
    if not name.isascii() or not name.replace("_", "").isalnum():
        raise RustExecuteError(f"Identifier '{name}' must consist of letters, digits, and underscores")
    if len(name) > 31:
        raise RustExecuteError("Identifier exceeds 31 bytes")
    if name in _literal_names:
        raise RustExecuteError(f"Identifier '{name}' is a reserved literal type")
    return Identifier(value=name)


def identifier_from_field(field: Field) -> Identifier:
    """Decode a field element to an Identifier (reverse of Identifier::to_field)."""
    # 和 snarkVM 一样取第一个 0 字节之前的内容，而不是只去掉末尾的 0
    try:
        name = field.dump().partition(b"\x00")[0].decode("utf-8")
    except UnicodeDecodeError as e:
        raise RustExecuteError("Invalid UTF-8 in identifier") from e
    return _dynamic_identifier(name)


async def resolve_dynamic_program_mapping(
    operands: list[Operand], registers: Registers, finalize_state: FinalizeState, db: Database, program: Program
) -> tuple[ProgramID, Identifier]:
    """Resolve program_name, program_network, mapping_name operands to (ProgramID, mapping Identifier)."""
    # snarkVM 5.x 起这三个操作数既可以是 field，也可以是 identifier 字面量
    async def load_identifier(operand: Operand) -> Identifier:
        plaintext = await load_plaintext_from_operand(operand, registers, finalize_state, db, program)
        if isinstance(plaintext, LiteralPlaintext):
            primitive = plaintext.literal.primitive
            if isinstance(primitive, Identifier):
                return _dynamic_identifier(primitive.data)
            if isinstance(primitive, Field):
                return identifier_from_field(primitive)
        raise RustExecuteError("dynamic mapping operands must be field or identifier literals")

    program_name = await load_identifier(operands[0])
    program_network = await load_identifier(operands[1])
    if not program_name.data.islower():
        raise RustExecuteError(f"Program name is invalid: {program_name}")
    if program_network != "aleo":
        raise RustExecuteError(f"Program network is invalid: {program_network}")
    program_id = ProgramID(name=program_name, network=program_network)
    mapping_name = await load_identifier(operands[2])
    return program_id, mapping_name


def load_future_from_operand(operand: Operand, registers: Registers, finalize_state: FinalizeState) -> Future:
    if not isinstance(operand, RegisterOperand):
        raise ValueError("operand is not register")
    register = operand.register
    return load_future_from_register(register, registers, finalize_state)

def load_future_from_register(register: Register, registers: Registers, finalize_state: FinalizeState) -> Future:
    if not isinstance(register, LocatorRegister):
        raise ValueError("register is not locator")
    value = registers[int(register.locator)]
    if not isinstance(value, FutureValue):
        raise TypeError("register is not future")
    return value.future

def store_plaintext_to_register(plaintext: Plaintext, register: Register, registers: Registers):
    if isinstance(register, LocatorRegister):
        registers[int(register.locator)] = PlaintextValue(plaintext=plaintext)
    # elif isinstance(register, AccessRegister):
    #     struct_ = registers[int(register.locator)]
    #     if not isinstance(struct_, StructPlaintext):
    #         raise TypeError("register is not struct")
    #     for i, identifier in enumerate(register.identifiers):
    #         if i == len(register.identifiers) - 1:
    #             struct_.set_member(identifier, plaintext)
    #         else:
    #             struct_ = struct_.get_member(identifier)
    #             if not isinstance(struct_, StructPlaintext):
    #                 raise TypeError("register is not struct")
    else:
        raise NotImplementedError