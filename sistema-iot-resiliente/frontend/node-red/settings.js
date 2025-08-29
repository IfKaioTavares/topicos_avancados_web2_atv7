module.exports = {
  flowFile: 'flows.json',

  editorTheme: {
    readOnly: false,
    deployButton: { type: 'default' }
  },

  httpAdminRoot: '/red', // editor now at /red
  httpNodeRoot: '/',  // endpoints HTTP In
  functionGlobalContext: {}
};