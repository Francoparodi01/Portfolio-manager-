"""Verifica la capa 2 desde cocos_telegram_bot con AGENT_SQL_DATABASE_URL. No imprime la clave."""
import asyncio, os
import asyncpg

async def main():
    url = os.getenv("AGENT_SQL_DATABASE_URL", "")
    if not url:
        print("FALTA AGENT_SQL_DATABASE_URL en el contenedor (¿hiciste up despues de editar .env?)"); return
    try:
        conn = await asyncpg.connect(url, timeout=10)
    except Exception as exc:
        print(f"LOGIN FALLA {type(exc).__name__}: la clave del .env no coincide con la de la migracion, o la migracion no corrio"); return
    try:
        print("usuario", await conn.fetchval("select current_user"))
        print("owner atado", "si" if await conn.fetchval("select agent_scope.bound_owner()") else "NO")
        print("filas visibles en agent_scope.decision_log", await conn.fetchval("select count(*) from agent_scope.decision_log"))
        try:
            await conn.fetchval("select count(*) from public.decision_log")
            print("MAL: el rol puede leer public.decision_log")
        except asyncpg.InsufficientPrivilegeError:
            print("OK: public.decision_log bloqueada para el rol")
    finally:
        await conn.close()

asyncio.run(main())
