"""SmartETL core: the engine, configuration, state and recovery layers.

``core/`` never imports the interfaces (``app.py`` / ``ui/``): the
interfaces depend on the core, never the other way round.
"""
