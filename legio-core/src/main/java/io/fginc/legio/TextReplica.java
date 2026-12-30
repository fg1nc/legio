package io.fginc.legio;

import io.fginc.legio.api.LegioEntries;
import io.fginc.legio.api.MapListener;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.MapRegistration;
import io.fginc.legio.api.TextEntries;

record TextReplica(String name, ReplicatedMap<String, String> entries) implements LegioEntries<String, String> {
    public String get(String key) {
        return entries.get(TextEntries.key(key));
    }

    public boolean containsKey(String key) {
        return entries.containsKey(TextEntries.key(key));
    }

    public String put(String key, String value) {
        return entries.putChecked(TextEntries.key(key), TextEntries.value(value), String.class);
    }

    public String remove(String key) {
        return entries.removeChecked(TextEntries.key(key), String.class);
    }

    public int size() {
        return entries.size();
    }

    public void clear() {
        entries.clear();
    }

    @Override
    public MapRegistration addEntryListener(MapListener<String, String> listener, boolean includeValue) {
        return entries.addEntryListener(new TextMap.Texts(listener), includeValue)::close;
    }

    @Override
    public MapRegistration addEntryListener(String key, MapListener<String, String> listener, boolean includeValue) {
        return entries.addEntryListener(TextEntries.key(key), new TextMap.Texts(listener), includeValue)::close;
    }

    @Override
    public MapRegistration addEntryListener(
            MapPredicate predicate, MapListener<String, String> listener, boolean includeValue) {
        EntryPredicate<String, String> condition = QuerySupport.require().where(predicate.where());
        return entries.addEntryListener(condition, new TextMap.Texts(listener), includeValue)::close;
    }
}
