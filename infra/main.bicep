// Minimal landing zone: az deployment group create -g <rg> -f infra/main.bicep -p prefix=awde
param prefix string
param location string = resourceGroup().location
var suffix = uniqueString(resourceGroup().id)

resource lake 'Microsoft.Storage/storageAccounts@2023-01-01' = {
  name: toLower('${prefix}lake${suffix}')
  location: location
  sku: { name: 'Standard_LRS' }
  kind: 'StorageV2'
  properties: { isHnsEnabled: true, minimumTlsVersion: 'TLS1_2', allowBlobPublicAccess: false, supportsHttpsTrafficOnly: true }
}
resource blobSvc 'Microsoft.Storage/storageAccounts/blobServices@2023-01-01' = { parent: lake, name: 'default' }
resource containers 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = [for c in ['bronze','silver','gold','config','logs']: {
  parent: blobSvc
  name: c
}]
resource adf 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: '${prefix}-adf-${suffix}'
  location: location
  identity: { type: 'SystemAssigned' }
}
resource kv 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: take('${prefix}kv${suffix}', 24)
  location: location
  properties: { sku: { family: 'A', name: 'standard' }, tenantId: subscription().tenantId, enableRbacAuthorization: true, enableSoftDelete: true }
}
resource dbx 'Microsoft.Databricks/workspaces@2023-02-01' = {
  name: '${prefix}-dbx-${suffix}'
  location: location
  sku: { name: 'premium' }
  properties: { managedResourceGroupId: subscriptionResourceId('Microsoft.Resources/resourceGroups', '${prefix}-dbx-managed-${suffix}') }
}
resource syn 'Microsoft.Synapse/workspaces@2021-06-01' = {
  name: '${prefix}-syn-${suffix}'
  location: location
  identity: { type: 'SystemAssigned' }
  properties: {
    defaultDataLakeStorage: { accountUrl: 'https://${lake.name}.dfs.${environment().suffixes.storage}', filesystem: 'config' }
    sqlAdministratorLogin: 'sqladmin'
    sqlAdministratorLoginPassword: 'REPLACE-via-keyvault-or-param-Aa1!'
  }
}
// ADF + Synapse identities read/write the lake (Storage Blob Data Contributor)
var contrib = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'ba92f5b4-2d11-453d-a403-e96b0029c9fe')
resource adfRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: lake
  name: guid(lake.id, adf.id, contrib)
  properties: { roleDefinitionId: contrib, principalId: adf.identity.principalId, principalType: 'ServicePrincipal' }
}
resource synRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: lake
  name: guid(lake.id, syn.id, contrib)
  properties: { roleDefinitionId: contrib, principalId: syn.identity.principalId, principalType: 'ServicePrincipal' }
}
output storageAccount string = lake.name
