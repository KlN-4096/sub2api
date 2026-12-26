<template>
  <BaseDialog :show="true" :title="`${label('route')} · ${group.name}`" :close-on-escape="!saving" :show-close-button="!saving" @close="emit('close')">
    <div class="space-y-3 text-sm">
      <p v-if="!settings && !error">{{ t('common.loading') }}</p>
      <template v-if="settings">
        <p class="leading-6 text-gray-600 dark:text-dark-300">{{ label('routeNotice') }}</p>
        <p v-if="settings.stale" class="text-amber-700 dark:text-amber-400">{{ label('stalePin') }}</p>
        <label class="block font-medium">
          {{ label('route') }}
          <select v-model.number="account" class="input mt-1.5" :disabled="saving">
            <option v-if="settings.stale" disabled :value="-1">{{ label('choose') }}</option>
            <option :value="0">{{ label('follow') }}</option>
            <option v-for="item in settings.accounts" :key="item.id" :value="item.id">
              {{ label('pin') }} · {{ item.name }} (#{{ item.id }})
            </option>
          </select>
        </label>
        <p v-if="account >= 0" class="leading-5 text-gray-500 dark:text-dark-300">{{ label(account === 0 ? 'followHint' : 'pinHint') }}</p>
        <p v-if="!settings.accounts.length" class="text-amber-700 dark:text-amber-400">{{ label('noAccounts') }}</p>
      </template>
      <p v-if="error" role="alert" class="text-red-600 dark:text-red-400">{{ error }}</p>
    </div>
    <template #footer>
      <div class="flex justify-end gap-2">
        <button type="button" class="btn btn-secondary" :disabled="saving" @click="emit('close')">{{ t('common.cancel') }}</button>
        <button type="button" class="btn btn-primary" :disabled="!settings || saving || account < 0" @click="save">{{ t('common.save') }}</button>
      </div>
    </template>
  </BaseDialog>
  <TotpStepUpDialog :controller="stepUp" />
</template>

<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { adminAPI } from '@/api/admin'
import type { CodexToolRouteSettings } from '@/api/admin/groups'
import BaseDialog from '@/components/common/BaseDialog.vue'
import TotpStepUpDialog from '@/components/auth/TotpStepUpDialog.vue'
import { isStepUpBlocked, isStepUpCancelled, stepUpBlockReason, useStepUp } from '@/composables/useStepUp'
import { useAppStore } from '@/stores/app'

const props = defineProps<{ group: { id: number; name: string } }>()
const emit = defineEmits<{ close: [] }>()
const { t } = useI18n()
const label = (key: string) => t(`admin.accounts.codexTools.${key}`)
const app = useAppStore()
const stepUp = useStepUp()
const settings = ref<CodexToolRouteSettings>()
const account = ref(-1)
const saving = ref(false)
const error = ref('')

onMounted(async () => {
  try {
    const data = await adminAPI.groups.getCodexToolRoute(props.group.id)
    settings.value = data
    account.value = data.stale ? -1 : data.account_id
  } catch {
    error.value = label('loadFailed')
  }
})

async function save() {
  const id = account.value
  saving.value = true
  error.value = ''
  try {
    await stepUp.run(() => adminAPI.groups.setCodexToolRoute(props.group.id, id))
    app.showSuccess(label('saved'))
    emit('close')
  } catch (err) {
    if (isStepUpCancelled(err)) return
    error.value = isStepUpBlocked(err)
      ? t(stepUpBlockReason(err) === 'STEP_UP_ADMIN_API_KEY_FORBIDDEN' ? 'stepUp.adminApiKeyForbidden' : 'stepUp.notEnabled')
      : label('saveFailed')
  } finally {
    saving.value = false
  }
}
</script>
