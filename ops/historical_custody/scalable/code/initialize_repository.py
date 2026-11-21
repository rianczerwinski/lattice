"""One local repository: retain interrupted attempts, reuse completed publication."""
from pathlib import Path
import json
import uuid
import history as h
import initialization as init


def initialize(home, binary):
    from lattice import snapshot_repository as backend
    home, binary = h.checked(home), h.checked(Path(binary).resolve())
    intent = {'home':str(home), 'binary':h.binding(binary), 'code':h.code_bindings(),
              'backend':h.binding(Path(backend.__file__).resolve()), 'python':h.binding(Path(h.sys.executable).resolve())}
    init.owned_directory(home, intent)
    final = home/'initialized'
    def admit(root):
        # Native config authentication and kit identity checks remain the
        # existing repository constructor's authority, not a status label.
        return backend.Repository(root/'repository',root/'kit',root/'control')
    if final.exists():
        init.owned_directory(final, intent)
        admit(final)
        return final
    attempts = sorted(home.glob('.native-init-attempt.*'))
    for staged in attempts:
        init.owned_directory(staged, intent)
        if (staged/'kit/recovery.json').is_file():
            admit(staged)
            init.publish_exclusive(staged,final)
            return final
    if len(attempts)>=3:
        raise ValueError('three retained native initialization attempts require inspection')
    staged = home/('.native-init-attempt.'+uuid.uuid4().hex)
    init.owned_directory(staged,intent)
    h.ev.atomic_json(home/'initialization-status.json', {'active':str(staged),'retained_attempts':[str(p) for p in attempts], 'remaining':['native-init','atomic-publication']})
    backend.Repository.initialize(staged/'repository',staged/'kit',staged/'control',binary=binary)
    init.publish_exclusive(staged,final)
    h.ev.atomic_json(home/'initialization-status.json', {'completed':str(final), 'retained_attempts':[str(p) for p in attempts], 'remaining':[]})
    return final
